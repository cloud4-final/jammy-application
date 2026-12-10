package sqsdrain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/testdb"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

type fakeQueue struct {
	mu         sync.Mutex
	batches    [][]types.Message // returned in order, then empty
	receives   []*sqs.ReceiveMessageInput
	deleted    []string
	released   [][]types.ChangeMessageVisibilityBatchRequestEntry
	attributes int
	trace      *[]string
	err        error
	releaseErr error
	block      chan struct{} // when set, ReceiveMessage waits for it or ctx
}

func (q *fakeQueue) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	if q.block != nil {
		select {
		case <-q.block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.receives = append(q.receives, in)
	if q.err != nil {
		return nil, q.err
	}
	if len(q.batches) == 0 {
		return &sqs.ReceiveMessageOutput{}, nil
	}
	batch := q.batches[0]
	q.batches = q.batches[1:]
	return &sqs.ReceiveMessageOutput{Messages: batch}, nil
}

func (q *fakeQueue) DeleteMessage(_ context.Context, in *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.deleted = append(q.deleted, aws.ToString(in.ReceiptHandle))
	if q.trace != nil {
		*q.trace = append(*q.trace, "delete")
	}
	return &sqs.DeleteMessageOutput{}, nil
}

func (q *fakeQueue) ChangeMessageVisibilityBatch(_ context.Context, in *sqs.ChangeMessageVisibilityBatchInput, _ ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.released = append(q.released, in.Entries)
	return &sqs.ChangeMessageVisibilityBatchOutput{}, q.releaseErr
}

func (q *fakeQueue) GetQueueAttributes(context.Context, *sqs.GetQueueAttributesInput, ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.attributes++
	return &sqs.GetQueueAttributesOutput{}, q.err
}

// releasedHandles lists each ChangeMessageVisibilityBatch call as "id:receipt:timeout" entries.
func (q *fakeQueue) releasedHandles() [][]string {
	q.mu.Lock()
	defer q.mu.Unlock()
	var out [][]string
	for _, entries := range q.released {
		var call []string
		for _, e := range entries {
			call = append(call, fmt.Sprintf("%s:%s:%d", aws.ToString(e.Id), aws.ToString(e.ReceiptHandle), e.VisibilityTimeout))
		}
		out = append(out, call)
	}
	return out
}

var testSecret = []byte("test-secret")

func testAuth() *hmacauth.Auth {
	return hmacauth.New(map[string][]byte{"router": testSecret}, 300)
}

// message returns body signed by the router now.
func message(body, receipt string) types.Message {
	return signedAt(body, receipt, time.Now().Unix())
}

func signedAt(body, receipt string, ts int64) types.Message {
	attr := func(v string) types.MessageAttributeValue {
		return types.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(v)}
	}
	return types.Message{Body: aws.String(body), ReceiptHandle: aws.String(receipt),
		MessageAttributes: map[string]types.MessageAttributeValue{
			"X-Jammy-Key-Id":    attr("router"),
			"X-Jammy-Timestamp": attr(strconv.FormatInt(ts, 10)),
			"X-Jammy-Signature": attr(hmacauth.Sign(testSecret, ts, "POST", "/v1/instructions", []byte(body))),
		}}
}

func payload(t *testing.T, fields map[string]any) string {
	t.Helper()
	base := map[string]any{
		"instruction_id": "queued", "target_reduction_kw": "25.000",
		"valid_from": "2026-11-23T01:00:00Z", "valid_until": "2026-11-23T02:00:00Z",
	}
	for k, v := range fields {
		base[k] = v
	}
	data, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func newDrain(t *testing.T, q Queue) (*Drain, *sdkmetric.ManualReader) {
	t.Helper()
	return newDrainWith(t, q, Options{})
}

func newDrainWith(t *testing.T, q Queue, opts Options) (*Drain, *sdkmetric.ManualReader) {
	t.Helper()
	if opts.Auth == nil {
		opts.Auth = testAuth()
	}
	reader := sdkmetric.NewManualReader()
	d, err := New(q, "https://queue.example/instructions.fifo", sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"), opts)
	if err != nil {
		t.Fatal(err)
	}
	return d, reader
}

func results(t *testing.T, reader *sdkmetric.ManualReader) []string {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := point.Attributes.Value("result")
				for range point.Value {
					out = append(out, result.AsString())
				}
			}
		}
	}
	sort.Strings(out)
	return out
}

func futurePayload(t *testing.T, id string) string {
	return payload(t, map[string]any{"instruction_id": id, "valid_until": "2099-11-23T02:00:00Z"})
}

// fakeLeader runs fn on a fake DB and records "commit" after it succeeds.
type fakeLeader struct {
	trace *[]string
	execs []string
	args  [][]any
	row   string
}

func (l *fakeLeader) Tx(_ context.Context, fn func(leader.DB) error) error {
	if err := fn(fakeDB{l: l}); err != nil {
		return err
	}
	*l.trace = append(*l.trace, "commit")
	return nil
}

// fakeDB embeds a nil pgx.Tx: methods it does not override panic.
type fakeDB struct {
	pgx.Tx
	l *fakeLeader
}

func (db fakeDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	db.l.execs = append(db.l.execs, sql)
	return pgconn.CommandTag{}, nil
}
func (fakeDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unused")
}
func (db fakeDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	db.l.execs = append(db.l.execs, sql)
	db.l.args = append(db.l.args, args)
	return row{db.l.row}
}

type row struct{ value string }

func (r row) Scan(dest ...any) error {
	*dest[0].(*string) = r.value
	return nil
}

// activeSeq answers from states in order, then repeats the last.
func activeSeq(states ...bool) func(context.Context) lease.State {
	var mu sync.Mutex
	return func(context.Context) lease.State {
		mu.Lock()
		defer mu.Unlock()
		state := states[0]
		if len(states) > 1 {
			states = states[1:]
		}
		return lease.State{Active: state, Epoch: 1}
	}
}

func TestDrainOnlyAsHolderDeletesAfterCommit(t *testing.T) {
	ctx := context.Background()
	trace := []string{}
	body := payload(t, map[string]any{"instruction_id": "expired", "target_reduction_kw": "12.500"})
	q := &fakeQueue{trace: &trace}
	l := &fakeLeader{trace: &trace, row: "expired"}
	d, _ := newDrain(t, q)

	if !d.DrainOnce(ctx, l, activeSeq(false)) || len(q.receives) != 0 {
		t.Fatal("drained without the lease")
	}

	q.batches = [][]types.Message{{message(body, "receipt")}}
	if !d.DrainOnce(ctx, l, activeSeq(true, false)) || len(l.execs) != 0 || len(q.deleted) != 0 {
		t.Fatalf("processed after losing the lease: execs=%d deleted=%v", len(l.execs), q.deleted)
	}

	q.batches = [][]types.Message{{message(body, "receipt")}}
	if !d.DrainOnce(ctx, l, activeSeq(true)) {
		t.Fatal("drain failed")
	}
	if !slices.Equal(trace, []string{"commit", "delete"}) || !slices.Equal(q.deleted, []string{"receipt"}) {
		t.Fatalf("trace %v deleted %v", trace, q.deleted)
	}
	if sql := l.execs[0]; !strings.Contains(sql, "expired") || !strings.Contains(sql, "valid_until") {
		t.Fatalf("insert sql %s", sql)
	}
	if id := l.args[0][0]; id != "expired" {
		t.Fatalf("insert args %v", l.args[0])
	}
	in := q.receives[len(q.receives)-1]
	if aws.ToString(in.QueueUrl) != "https://queue.example/instructions.fifo" || in.MaxNumberOfMessages != 10 ||
		in.WaitTimeSeconds != 20 || !slices.Equal(in.MessageAttributeNames, []string{"valid_until", "X-Jammy-Key-Id", "X-Jammy-Timestamp", "X-Jammy-Signature"}) {
		t.Fatalf("receive %+v", in)
	}

	q.batches = [][]types.Message{{message(body, "receipt")}}
	q.deleted = nil
	if !d.DrainOnce(ctx, l, activeSeq(true, true, false)) {
		t.Fatal("drain failed")
	}
	if !slices.Equal(trace, []string{"commit", "delete", "commit"}) || len(q.deleted) != 0 {
		t.Fatalf("trace %v deleted %v", trace, q.deleted)
	}
}

func TestSQSNulBytesInvalidWithoutPostgres(t *testing.T) {
	for _, fields := range []map[string]any{
		{"instruction_id": "bad\x00id"},
		{"instruction_id": "ok-id", "routing_keys": []string{"solar\x00-1"}},
	} {
		trace := []string{}
		q := &fakeQueue{batches: [][]types.Message{{message(payload(t, fields), "receipt")}}}
		l := &fakeLeader{trace: &trace}
		d, reader := newDrain(t, q)
		if !d.DrainOnce(context.Background(), l, activeSeq(true)) {
			t.Fatal("drain failed")
		}
		if len(l.execs) != 0 || len(q.deleted) != 0 || !slices.Equal(results(t, reader), []string{"invalid"}) {
			t.Fatalf("execs %v deleted %v", l.execs, q.deleted)
		}
	}
}

func routerMessage(body, receipt, validUntil string) types.Message {
	msg := message(body, receipt)
	msg.MessageAttributes[ValidUntil] = types.MessageAttributeValue{DataType: aws.String("Number"), StringValue: aws.String(validUntil)}
	return msg
}

func TestExpiredValidUntilDeleted(t *testing.T) {
	now := time.Now().Unix()
	body := futurePayload(t, "router-expired")
	q := &fakeQueue{batches: [][]types.Message{{
		routerMessage(body, "expired", strconv.FormatInt(now-1, 10)),
		routerMessage(body, "valid", strconv.FormatInt(now+900, 10)),
	}}}
	l := &fakeLeader{trace: &[]string{}, row: "router-expired"}
	d, reader := newDrain(t, q)
	if !d.DrainOnce(context.Background(), l, activeSeq(true)) {
		t.Fatal("drain failed")
	}
	if !slices.Equal(q.deleted, []string{"expired", "valid"}) {
		t.Fatalf("deleted %v", q.deleted)
	}
	// Only the valid message reaches PostgreSQL.
	if len(l.execs) != 1 {
		t.Fatalf("execs %d", len(l.execs))
	}
	if got := results(t, reader); !slices.Equal(got, []string{"expired", "inserted"}) {
		t.Fatalf("results %v", got)
	}
}

func TestReceiveTimeoutOutlastsLongPoll(t *testing.T) {
	if ReceiveTimeout <= WaitSeconds*time.Second {
		t.Fatalf("receive timeout %v", ReceiveTimeout)
	}
}

func TestRouterExpiryToleratesMissingAttributes(t *testing.T) {
	d, _ := newDrain(t, &fakeQueue{})
	for _, msg := range []types.Message{
		message("{}", "r"),
		{MessageAttributes: map[string]types.MessageAttributeValue{ValidUntil: {}}},
		routerMessage("{}", "r", "soon"),
	} {
		if d.routerExpired(msg) {
			t.Fatalf("expired %+v", msg)
		}
	}
}

func TestDrainStopsPromptlyOnShutdown(t *testing.T) {
	q := &fakeQueue{block: make(chan struct{})}
	defer close(q.block)
	d, reader := newDrain(t, q)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan bool)
	go func() { done <- d.DrainOnce(ctx, &fakeLeader{trace: &[]string{}}, activeSeq(true)) }()
	time.Sleep(50 * time.Millisecond)
	began := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("a cancelled long poll blocked the drain")
	}
	if time.Since(began) > time.Second || len(q.deleted) != 0 || len(results(t, reader)) != 0 {
		t.Fatalf("deleted %v results %v", q.deleted, results(t, reader))
	}
}

// receiverOnly long-polls; any other call fails the test through the nil Queue.
type receiverOnly struct{ *fakeQueue }

func TestReceiverUsedForLongPollAndQueueForShortCalls(t *testing.T) {
	client := &fakeQueue{}
	receiver := &fakeQueue{batches: [][]types.Message{{message(futurePayload(t, "i-1"), "rh-1")}}}
	d, _ := newDrainWith(t, client, Options{Receiver: receiverOnly{receiver}})
	if !d.Ready(context.Background()) {
		t.Fatal("not ready")
	}
	if !d.DrainOnce(context.Background(), &fakeLeader{trace: &[]string{}, row: "i-1"}, activeSeq(true)) {
		t.Fatal("drain failed")
	}
	if len(receiver.receives) != 1 || len(client.receives) != 0 {
		t.Fatalf("receives client=%d receiver=%d", len(client.receives), len(receiver.receives))
	}
	if !slices.Equal(client.deleted, []string{"rh-1"}) || len(receiver.deleted) != 0 {
		t.Fatalf("deleted client=%v receiver=%v", client.deleted, receiver.deleted)
	}
	if client.attributes != 1 || receiver.attributes != 0 {
		t.Fatalf("attributes client=%d receiver=%d", client.attributes, receiver.attributes)
	}
}

func TestVisibilityResetOnLeaseLoss(t *testing.T) {
	q := &fakeQueue{batches: [][]types.Message{{
		message(futurePayload(t, "i-1"), "rh-1"),
		message(futurePayload(t, "i-2"), "rh-2"),
		message(futurePayload(t, "i-3"), "rh-3"),
	}}}
	d, _ := newDrain(t, q)
	// before receive, before msg 1, before delete of msg 1, before msg 2.
	if !d.DrainOnce(context.Background(), &fakeLeader{trace: &[]string{}, row: "i-1"}, activeSeq(true, true, true, false)) {
		t.Fatal("lease loss reported a failure")
	}
	if !slices.Equal(q.deleted, []string{"rh-1"}) {
		t.Fatalf("deleted %v", q.deleted)
	}
	if got := q.releasedHandles(); len(got) != 1 || !slices.Equal(got[0], []string{"0:rh-2:0", "1:rh-3:0"}) {
		t.Fatalf("released %v", got)
	}
}

func TestVisibilityResetInBatchesOfTen(t *testing.T) {
	var batch []types.Message
	for i := range 12 {
		batch = append(batch, message(futurePayload(t, fmt.Sprint(i)), fmt.Sprintf("rh-%d", i)))
	}
	q := &fakeQueue{batches: [][]types.Message{batch}}
	d, _ := newDrain(t, q)
	d.DrainOnce(context.Background(), &fakeLeader{trace: &[]string{}}, activeSeq(true, false))
	if got := q.releasedHandles(); len(got) != 2 || len(got[0]) != 10 || !slices.Equal(got[1], []string{"0:rh-10:0", "1:rh-11:0"}) {
		t.Fatalf("released %v", got)
	}
}

// failLeader fails every transaction and counts the attempts.
type failLeader struct{ calls int }

func (l *failLeader) Tx(context.Context, func(leader.DB) error) error {
	l.calls++
	return errors.New("postgres unavailable")
}

func TestInsertFailureReleasesFailedAndLaterMessages(t *testing.T) {
	q := &fakeQueue{batches: [][]types.Message{{message(futurePayload(t, "i-1"), "rh-1"), message(futurePayload(t, "i-2"), "rh-2")}}}
	l := &failLeader{}
	d, _ := newDrain(t, q)
	if d.DrainOnce(context.Background(), l, activeSeq(true)) {
		t.Fatal("insert failure reported success")
	}
	if l.calls != 1 || len(q.deleted) != 0 || len(q.receives) != 1 {
		t.Fatalf("inserts %d deleted %v receives %d", l.calls, q.deleted, len(q.receives))
	}
	if got := q.releasedHandles(); len(got) != 1 || !slices.Equal(got[0], []string{"0:rh-1:0", "1:rh-2:0"}) {
		t.Fatalf("released %v", got)
	}
}

func TestVisibilityResetErrorIgnored(t *testing.T) {
	q := &fakeQueue{
		batches:    [][]types.Message{{message(futurePayload(t, "i-1"), "rh-1")}},
		releaseErr: errors.New("InternalError"),
	}
	d, _ := newDrain(t, q)
	if d.DrainOnce(context.Background(), &failLeader{}, activeSeq(true)) {
		t.Fatal("insert failure reported success")
	}
	if len(q.releasedHandles()) != 1 {
		t.Fatal("no visibility reset")
	}
}

func TestReceiveErrorCountsAndFails(t *testing.T) {
	q := &fakeQueue{err: errors.New("endpoint unavailable")}
	d, reader := newDrain(t, q)
	if d.DrainOnce(context.Background(), &fakeLeader{trace: &[]string{}}, activeSeq(true)) {
		t.Fatal("receive error reported success")
	}
	if d.Ready(context.Background()) || !slices.Equal(results(t, reader), []string{"error"}) {
		t.Fatal("receive error not reported")
	}
}

func leading(t *testing.T) (*pgxpool.Pool, *leader.Leader) {
	t.Helper()
	ctx := context.Background()
	_, pool := testdb.New(t)
	ld := leader.New(pool, "dispatcher", "a")
	if _, ok, err := ld.TryAcquire(ctx); err != nil || !ok {
		t.Fatalf("acquire %v %v", ok, err)
	}
	t.Cleanup(func() { ld.Release(ctx, 0) })
	return pool, ld
}

func TestSQSDrainIdempotentAndDeletes(t *testing.T) {
	ctx := context.Background()
	pool, ld := leading(t)
	body := payload(t, nil)
	conflicting := payload(t, map[string]any{"target_reduction_kw": "1.000"})
	q := &fakeQueue{batches: [][]types.Message{{
		message(body, "r1"), message(body, "r2"), message(conflicting, "r3"), message("{}", "r4"),
	}}}
	d, reader := newDrain(t, q)
	if !d.DrainOnce(ctx, ld, activeSeq(true)) {
		t.Fatal("drain failed")
	}
	var stored []byte
	var source, status, target string
	if err := pool.QueryRow(ctx, `SELECT body, source, status, target_reduction_kw::text FROM jammy.instructions
		WHERE instruction_id = 'queued'`).Scan(&stored, &source, &status, &target); err != nil {
		t.Fatal(err)
	}
	if string(stored) != body || source != "sqs" || status != "expired" || target != "25.000" {
		t.Fatalf("stored %s %s %s %s", stored, source, status, target)
	}
	if got := results(t, reader); !slices.Equal(got, []string{"conflict", "duplicate", "inserted", "invalid"}) {
		t.Fatalf("results %v", got)
	}
	if !slices.Equal(q.deleted, []string{"r1", "r2"}) {
		t.Fatalf("deleted %v", q.deleted)
	}
}

type event struct {
	Type, Site, InstructionID string
	Generation, Epoch         *int64
	Data                      map[string]any
}

func events(t *testing.T, pool *pgxpool.Pool, kind string) []event {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT event_type, site_id, instruction_id, generation, epoch, data FROM jammy.control_events
		WHERE $1 = '' OR event_type = $1 ORDER BY seq`, kind)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (event, error) {
		var e event
		return e, r.Scan(&e.Type, &e.Site, &e.InstructionID, &e.Generation, &e.Epoch, &e.Data)
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestSQSDrainEvents(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		ctx := context.Background()
		pool, ld := leading(t)
		body := []byte(payload(t, map[string]any{"valid_until": time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)}))
		d, _ := newDrainWith(t, &fakeQueue{}, Options{ControlEvents: enabled, SiteID: "site-a"})
		for _, want := range []string{"inserted", "duplicate"} {
			if got, err := d.insert(ctx, ld, body); err != nil || got != want {
				t.Fatalf("enabled=%v: %s %v", enabled, got, err)
			}
		}
		received := events(t, pool, "")
		if !enabled && len(received) != 0 {
			t.Fatalf("events %+v", received)
		}
		if enabled {
			if len(received) != 1 {
				t.Fatalf("events %+v", received)
			}
			e := received[0]
			if e.Type != "instruction.received" || e.Site != "site-a" || e.InstructionID != "queued" ||
				e.Generation != nil || e.Epoch != nil {
				t.Fatalf("event %+v", e)
			}
			if e.Data["status"] != "accepted" || e.Data["source"] != "sqs" || e.Data["routing_keys"] != nil ||
				e.Data["target_reduction_kw"] != "25.000" {
				t.Fatalf("data %v", e.Data)
			}
			for _, key := range []string{"valid_from", "valid_until", "body_sha256"} {
				if _, ok := e.Data[key]; !ok {
					t.Fatalf("data %v lacks %s", e.Data, key)
				}
			}
		}
		if _, err := pool.Exec(ctx, "UPDATE jammy.instructions SET valid_until = now()"); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if got, err := d.insert(ctx, ld, body); err != nil || got != "duplicate" {
				t.Fatalf("enabled=%v: %s %v", enabled, got, err)
			}
		}
		statuses := events(t, pool, "instruction.status")
		if enabled {
			if len(statuses) != 1 || statuses[0].Data["status"] != "expired" || statuses[0].Data["previous_status"] != "accepted" {
				t.Fatalf("status events %+v", statuses)
			}
		} else if len(statuses) != 0 {
			t.Fatalf("status events %+v", statuses)
		}
	}
}

func TestSQSDrainEventRoutingKeys(t *testing.T) {
	ctx := context.Background()
	pool, ld := leading(t)
	body := []byte(payload(t, map[string]any{"valid_until": "2099-11-23T02:00:00Z", "routing_keys": []string{"solar-1", "solar-2"}}))
	d, _ := newDrainWith(t, &fakeQueue{}, Options{ControlEvents: true, SiteID: "site-a"})
	if got, err := d.insert(ctx, ld, body); err != nil || got != "inserted" {
		t.Fatalf("%s %v", got, err)
	}
	received := events(t, pool, "instruction.received")
	if len(received) != 1 || fmt.Sprint(received[0].Data["routing_keys"]) != "[solar-1 solar-2]" {
		t.Fatalf("events %+v", received)
	}
}

func TestSignatureVerifiedBeforeInsert(t *testing.T) {
	now := time.Now().Unix()
	body := futurePayload(t, "signed")
	tampered := message(body, "tampered")
	tampered.Body = aws.String(futurePayload(t, "other"))
	wrongKey := message(body, "wrong-key")
	wrongKey.MessageAttributes["X-Jammy-Signature"] = types.MessageAttributeValue{DataType: aws.String("String"),
		StringValue: aws.String(hmacauth.Sign([]byte("other-secret"), now, "POST", "/v1/instructions", []byte(body)))}
	unknownKey := message(body, "unknown-key")
	unknownKey.MessageAttributes["X-Jammy-Key-Id"] = types.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String("other")}
	missing := message(body, "missing")
	delete(missing.MessageAttributes, "X-Jammy-Signature")
	for _, msg := range []types.Message{
		tampered, wrongKey, unknownKey, missing,
		signedAt(body, "too-old", now-1300),
		signedAt(body, "future", now+600),
	} {
		trace := []string{}
		q := &fakeQueue{batches: [][]types.Message{{msg}}}
		l := &fakeLeader{trace: &trace, row: "signed"}
		d, reader := newDrain(t, q)
		if !d.DrainOnce(context.Background(), l, activeSeq(true)) {
			t.Fatal("drain failed")
		}
		if len(l.execs) != 0 || len(q.deleted) != 0 || !slices.Equal(results(t, reader), []string{"invalid"}) {
			t.Fatalf("%s: execs %v deleted %v", aws.ToString(msg.ReceiptHandle), l.execs, q.deleted)
		}
	}
	for _, msg := range []types.Message{message(body, "fresh"), signedAt(body, "queued-10m", now-600)} {
		trace := []string{}
		q := &fakeQueue{batches: [][]types.Message{{msg}}}
		l := &fakeLeader{trace: &trace, row: "signed"}
		d, reader := newDrain(t, q)
		if !d.DrainOnce(context.Background(), l, activeSeq(true)) {
			t.Fatal("drain failed")
		}
		if len(l.execs) != 1 || !slices.Equal(q.deleted, []string{aws.ToString(msg.ReceiptHandle)}) ||
			!slices.Equal(results(t, reader), []string{"inserted"}) {
			t.Fatalf("%s: execs %v deleted %v", aws.ToString(msg.ReceiptHandle), l.execs, q.deleted)
		}
	}
}

func TestCustomSignatureAttributeNames(t *testing.T) {
	body := futurePayload(t, "custom")
	msg := message(body, "custom")
	for old, renamed := range map[string]string{"X-Jammy-Key-Id": "Kid", "X-Jammy-Timestamp": "Ts", "X-Jammy-Signature": "Sig"} {
		msg.MessageAttributes[renamed] = msg.MessageAttributes[old]
		delete(msg.MessageAttributes, old)
	}
	q := &fakeQueue{batches: [][]types.Message{{msg}}}
	l := &fakeLeader{trace: &[]string{}, row: "custom"}
	d, reader := newDrainWith(t, q, Options{Auth: testAuth().WithHeaders(hmacauth.Headers{KeyID: "Kid", Timestamp: "Ts", Signature: "Sig"})})
	if !d.DrainOnce(context.Background(), l, activeSeq(true)) || !slices.Equal(results(t, reader), []string{"inserted"}) {
		t.Fatal("custom attribute names not used")
	}
	if !slices.Equal(q.receives[0].MessageAttributeNames, []string{"valid_until", "Kid", "Ts", "Sig"}) {
		t.Fatalf("receive %v", q.receives[0].MessageAttributeNames)
	}
}

func TestNewRequiresAuthAndExportsZeroSeries(t *testing.T) {
	meter := sdkmetric.NewMeterProvider().Meter("test")
	if _, err := New(&fakeQueue{}, "u", meter, Options{}); err == nil {
		t.Fatal("drain built without HMAC auth")
	}
	reader := sdkmetric.NewManualReader()
	if _, err := New(&fakeQueue{}, "u", sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"), Options{Auth: testAuth()}); err != nil {
		t.Fatal(err)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, point := range rm.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64]).DataPoints {
		result, _ := point.Attributes.Value("result")
		if point.Value == 0 {
			got = append(got, result.AsString())
		}
	}
	sort.Strings(got)
	if !slices.Equal(got, []string{"conflict", "duplicate", "error", "expired", "inserted", "invalid"}) {
		t.Fatalf("zero series %v", got)
	}
}

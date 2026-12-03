package controlevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

var (
	natsOnce      sync.Once
	natsURL       string
	natsContainer string
	natsSkip      string
	natsErr       error
)

// newNATS returns a JetStream server URL from DISPATCHER_TEST_NATS or a
// nats:2.15.3 container, and skips the test when neither is available.
func newNATS(t *testing.T) string {
	t.Helper()
	natsOnce.Do(func() {
		if url := os.Getenv("DISPATCHER_TEST_NATS"); url != "" {
			natsURL = url
		} else if _, err := exec.LookPath("docker"); err != nil {
			natsSkip = "no DISPATCHER_TEST_NATS and no docker"
			return
		} else {
			natsContainer, natsErr = docker("run", "-d", "-p", "127.0.0.1::4222", "nats:2.15.3", "--jetstream")
			if natsErr != nil {
				return
			}
			var addr string
			if addr, natsErr = docker("port", natsContainer, "4222/tcp"); natsErr != nil {
				return
			}
			natsURL = "nats://" + addr
		}
		deadline := time.Now().Add(30 * time.Second)
		for {
			nc, err := nats.Connect(natsURL, nats.Timeout(time.Second))
			if err == nil {
				js, _ := jetstream.New(nc)
				_, err = js.AccountInfo(context.Background())
				nc.Close()
			}
			if err == nil {
				return
			}
			if time.Now().After(deadline) {
				natsErr = fmt.Errorf("nats did not become ready: %w", err)
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	if natsSkip != "" {
		t.Skip(natsSkip)
	}
	if natsErr != nil {
		t.Fatal(natsErr)
	}
	return natsURL
}

func connectJS(t *testing.T, url string, opts ...nats.Option) jetstream.JetStream {
	t.Helper()
	nc, err := nats.Connect(url, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return js
}

type metrics struct{ reader *sdkmetric.ManualReader }

func (m metrics) collect(t *testing.T) (map[string]int64, *int64) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := m.reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int64{}
	var backlog *int64
	for _, scope := range rm.ScopeMetrics {
		for _, metric := range scope.Metrics {
			switch data := metric.Data.(type) {
			case metricdata.Sum[int64]:
				for _, point := range data.DataPoints {
					result, _ := point.Attributes.Value("result")
					counts[result.AsString()] += point.Value
				}
			case metricdata.Gauge[int64]:
				for _, point := range data.DataPoints {
					backlog = &point.Value
				}
			}
		}
	}
	return counts, backlog
}

func held(context.Context) (bool, error) { return true, nil }

func relayFor(t *testing.T, pool *pgxpool.Pool, js jetstream.JetStream, stream string, active ActiveLease) (*Relay, metrics) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	if active == nil {
		active = held
	}
	cfg := RelayConfig{Stream: stream, MaxAge: time.Hour, MaxBytes: 1024 * 1024, Active: active}
	return NewRelay(pool, js, cfg, provider.Meter("test")), metrics{reader}
}

func streamName() string { return fmt.Sprintf("control-%d", time.Now().UnixNano()) }

func addEvents(t *testing.T, pool *pgxpool.Pool, count int) {
	t.Helper()
	for i := range count {
		mustExec(t, pool, `
            INSERT INTO jammy.control_events
                (event_type, site_id, instruction_id, generation, epoch, data)
            VALUES ('command.result', 'site-a', $1, 2, 3, '{"status": "acked"}')
            `, fmt.Sprintf("instruction-%d", i))
	}
}

func unpublished(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(context.Background(),
		"SELECT count(*) FROM jammy.control_events WHERE published_at IS NULL").Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

// fakeJS records or fails publishes; other methods are not used by Relay.
type fakeJS struct {
	jetstream.JetStream
	publish func(*nats.Msg) error
}

func (f fakeJS) PublishMsg(ctx context.Context, msg *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if err := f.publish(msg); err != nil {
		return nil, err
	}
	return &jetstream.PubAck{}, nil
}

// test_control_events.py::test_control_events_schema
func TestControlEventsSchema(t *testing.T) {
	pool := newDB(t)
	var hasID bool
	var published *time.Time
	var formatted string
	err := pool.QueryRow(context.Background(), `
        INSERT INTO jammy.control_events (event_type, site_id, data)
        VALUES ('ranking.updated', 'site-a', '{}')
        RETURNING event_id IS NOT NULL, published_at,
                  jammy.rfc3339_ms('2026-11-30 01:02:03.4567+09')`).Scan(&hasID, &published, &formatted)
	if err != nil {
		t.Fatal(err)
	}
	if !hasID || published != nil || formatted != "2026-11-29T16:02:03.456Z" {
		t.Fatalf("got (%v, %v, %q)", hasID, published, formatted)
	}
	_, err = pool.Exec(context.Background(),
		"INSERT INTO jammy.control_events (event_type, site_id, data) VALUES ('other', 'site-a', '{}')")
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
		t.Fatalf("want check violation, got %v", err)
	}
}

func TestRecordWritesRowAndNulls(t *testing.T) {
	pool := newDB(t)
	generation, epoch := int64(7), int64(3)
	err := pgx.BeginFunc(context.Background(), pool, func(tx pgx.Tx) error {
		if err := Record(context.Background(), tx, Event{
			Type: InstructionStatus, SiteID: "site-a", InstructionID: "i-1",
			Generation: &generation, Epoch: &epoch,
			Data: map[string]any{"status": "expired", "previous_status": "accepted"},
		}); err != nil {
			return err
		}
		return Record(context.Background(), tx, Event{Type: RankingUpdated, SiteID: "site-a"})
	})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(context.Background(), `
        SELECT event_type, site_id, instruction_id, generation, epoch, data::text
        FROM jammy.control_events ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var typ, site, data string
		var instruction *string
		var gen, ep *int64
		if err := rows.Scan(&typ, &site, &instruction, &gen, &ep, &data); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprint(typ, site, deref(instruction), deref(gen), deref(ep), data))
	}
	want := []string{
		fmt.Sprint("instruction.status", "site-a", "i-1", "7", "3",
			`{"status": "expired", "previous_status": "accepted"}`),
		fmt.Sprint("ranking.updated", "site-a", "<nil>", "<nil>", "<nil>", "{}"),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q\nwant %q", got, want)
	}
}

func deref[T any](v *T) string {
	if v == nil {
		return "<nil>"
	}
	return fmt.Sprint(*v)
}

func repoFile(t *testing.T, parts ...string) []byte {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	raw, err := os.ReadFile(filepath.Join(append([]string{filepath.Dir(file), "..", "..", "..", ".."}, parts...)...))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// The five event types match the contract examples and the table CHECK.
func TestEventTypesMatchContract(t *testing.T) {
	var cases []map[string]any
	if err := json.Unmarshal(repoFile(t, "contracts", "testdata", "control_event_cases.json"), &cases); err != nil {
		t.Fatal(err)
	}
	var fromCases []string
	for _, c := range cases {
		fromCases = append(fromCases, c["event_type"].(string))
	}
	ours := []string{InstructionReceived, InstructionAllocated, CommandResult, InstructionStatus, RankingUpdated}
	if !reflect.DeepEqual(fromCases, ours) {
		t.Fatalf("contract types %v, package types %v", fromCases, ours)
	}
	migration := string(repoFile(t, "contracts", "db", "migrations", "0005_control_events.up.sql"))
	for _, typ := range ours {
		if !strings.Contains(migration, "'"+typ+"'") {
			t.Fatalf("%s missing from 0005 CHECK", typ)
		}
	}
}

// test_control_events.py::test_relay_publishes_rows_and_marks_them
func TestRelayPublishesRowsAndMarksThem(t *testing.T) {
	pool := newDB(t)
	js := connectJS(t, newNATS(t))
	stream := streamName()
	relay, m := relayFor(t, pool, js, stream, nil)
	ctx := context.Background()
	if err := relay.EnsureStream(ctx); err != nil {
		t.Fatal(err)
	}
	if err := relay.EnsureStream(ctx); err != nil { // An existing stream is updated.
		t.Fatal(err)
	}
	addEvents(t, pool, 3)
	published, more, err := relay.publishOnce(ctx)
	if err != nil || more || published != 3 {
		t.Fatalf("publishOnce = %d, %v, %v", published, more, err)
	}
	if n := unpublished(t, pool); n != 0 {
		t.Fatalf("unpublished = %d", n)
	}
	counts, backlog := m.collect(t)
	if !reflect.DeepEqual(counts, map[string]int64{"published": 3}) || backlog == nil || *backlog != 3 {
		t.Fatalf("metrics = %v, %v", counts, deref(backlog))
	}
	s, err := js.Stream(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	info := s.CachedInfo()
	if info.State.Msgs != 3 || !reflect.DeepEqual(info.Config.Subjects, []string{"jammy.control." + stream + ".>"}) ||
		info.Config.Discard != jetstream.DiscardNew || info.Config.Duplicates != DuplicateWindow {
		t.Fatalf("stream info = %+v", info)
	}
	msg, err := s.GetMsg(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	var envelope map[string]any
	if err := json.Unmarshal(msg.Data, &envelope); err != nil {
		t.Fatal(err)
	}
	if msg.Subject != "jammy.control."+stream+".command.result" {
		t.Fatalf("subject = %s", msg.Subject)
	}
	wantHeaders := nats.Header{
		"Nats-Msg-Id":          {envelope["event_id"].(string)},
		"Content-Type":         {"application/json"},
		"Jammy-Event-Type":     {"command.result"},
		"Nats-Expected-Stream": {stream},
	}
	if !reflect.DeepEqual(msg.Header, wantHeaders) {
		t.Fatalf("headers = %v", msg.Header)
	}
	if !strings.HasSuffix(envelope["occurred_at"].(string), "Z") || envelope["event_id"] == "" ||
		envelope["seq"].(float64) <= 0 {
		t.Fatalf("envelope = %v", envelope)
	}
	delete(envelope, "occurred_at")
	delete(envelope, "event_id")
	delete(envelope, "seq")
	want := map[string]any{
		"schema_version": float64(1), "event_type": "command.result", "site_id": "site-a",
		"instruction_id": "instruction-0", "generation": float64(2), "epoch": float64(3),
		"data": map[string]any{"status": "acked"},
	}
	if !reflect.DeepEqual(envelope, want) {
		t.Fatalf("envelope = %v", envelope)
	}
}

// test_control_events.py::test_relay_keeps_rows_during_outage
func TestRelayKeepsRowsDuringOutage(t *testing.T) {
	pool := newDB(t)
	addEvents(t, pool, 3)
	down := true
	var sent int
	js := fakeJS{publish: func(*nats.Msg) error {
		if down {
			return nats.ErrConnectionClosed
		}
		sent++
		return nil
	}}
	relay, _ := relayFor(t, pool, js, "unused", nil)
	if _, err := relay.RunOnce(context.Background()); !errors.Is(err, nats.ErrConnectionClosed) {
		t.Fatalf("err = %v", err)
	}
	if n := unpublished(t, pool); n != 3 {
		t.Fatalf("unpublished = %d", n)
	}
	down = false
	if published, err := relay.RunOnce(context.Background()); err != nil || published != 3 || sent != 3 {
		t.Fatalf("RunOnce = %d, %v (sent %d)", published, err, sent)
	}
	if n := unpublished(t, pool); n != 0 {
		t.Fatalf("unpublished = %d", n)
	}
}

// test_control_events.py::test_relay_republishes_after_failed_mark_without_duplicates
func TestRelayRepublishesAfterFailedMarkWithoutDuplicates(t *testing.T) {
	pool := newDB(t)
	js := connectJS(t, newNATS(t))
	stream := streamName()
	relay, _ := relayFor(t, pool, js, stream, nil)
	ctx := context.Background()
	if err := relay.EnsureStream(ctx); err != nil {
		t.Fatal(err)
	}
	addEvents(t, pool, 3)
	lost := errors.New("lost before update")
	relay.mark = func(context.Context, []int64) error { return lost }
	if _, err := relay.RunOnce(ctx); !errors.Is(err, lost) {
		t.Fatalf("err = %v", err)
	}
	if n := unpublished(t, pool); n != 3 {
		t.Fatalf("unpublished = %d", n)
	}
	relay.mark = relay.markPublished
	if _, err := relay.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if n := unpublished(t, pool); n != 0 {
		t.Fatalf("unpublished = %d", n)
	}
	s, err := js.Stream(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	if msgs := s.CachedInfo().State.Msgs; msgs != 3 {
		t.Fatalf("stream has %d messages", msgs)
	}
}

// test_control_events.py::test_relay_without_active_lease_publishes_nothing
func TestRelayWithoutActiveLeasePublishesNothing(t *testing.T) {
	pool := newDB(t)
	addEvents(t, pool, 3)
	inactive := func(context.Context) (bool, error) { return false, nil }
	relay, m := relayFor(t, pool, nil, "unused", inactive)
	published, more, err := relay.publishOnce(context.Background())
	if err != nil || more || published != 0 {
		t.Fatalf("publishOnce = %d, %v, %v", published, more, err)
	}
	_, backlog := m.collect(t)
	if n := unpublished(t, pool); n != 3 || backlog == nil || *backlog != 3 {
		t.Fatalf("unpublished %d backlog %s", n, deref(backlog))
	}
}

// test_control_events.py::test_relay_purges_only_old_published_rows
func TestRelayPurgesOnlyOldPublishedRows(t *testing.T) {
	pool := newDB(t)
	addEvents(t, pool, 3)
	mustExec(t, pool, `
        UPDATE jammy.control_events SET occurred_at = now() - interval '30 days',
            published_at = CASE instruction_id
                WHEN 'instruction-0' THEN now() - interval '8 days'
                WHEN 'instruction-1' THEN now() - interval '6 days' END`)
	relay, _ := relayFor(t, pool, nil, "unused", nil)
	if err := relay.Purge(context.Background()); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(context.Background(), "SELECT instruction_id FROM jammy.control_events ORDER BY seq")
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []string{"instruction-1", "instruction-2"}) {
		t.Fatalf("remaining = %v", got)
	}
}

// RunOnce purges at its first call and then once per PurgeInterval.
func TestRelayPurgesOnInterval(t *testing.T) {
	pool := newDB(t)
	now := time.Now()
	relay, _ := relayFor(t, pool, fakeJS{publish: func(*nats.Msg) error { return nil }}, "unused", nil)
	relay.now = func() time.Time { return now }
	relay.purgeAt = now
	old := func() {
		addEvents(t, pool, 1)
		mustExec(t, pool, "UPDATE jammy.control_events SET published_at = now() - interval '8 days'")
	}
	count := func() int {
		var n int
		if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM jammy.control_events").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	old()
	if _, err := relay.RunOnce(context.Background()); err != nil || count() != 0 {
		t.Fatalf("first RunOnce: %v, %d rows", err, count())
	}
	old()
	now = now.Add(PurgeInterval - time.Second)
	if _, err := relay.RunOnce(context.Background()); err != nil || count() != 1 {
		t.Fatalf("early RunOnce: %v, %d rows", err, count())
	}
	now = now.Add(time.Second)
	if _, err := relay.RunOnce(context.Background()); err != nil || count() != 0 {
		t.Fatalf("due RunOnce: %v, %d rows", err, count())
	}
}

// test_control_events.py::test_relay_reports_backlog_while_nats_is_unreachable_at_start
func TestRelayReportsBacklogWhileNATSIsUnreachableAtStart(t *testing.T) {
	saved := prepareTimeout
	prepareTimeout = 200 * time.Millisecond
	t.Cleanup(func() { prepareTimeout = saved })
	pool := newDB(t)
	addEvents(t, pool, 3)
	// Like natsx.Connect: the connection keeps retrying in the background.
	js := connectJS(t, "nats://127.0.0.1:1", nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1))
	relay, m := relayFor(t, pool, js, streamName(), nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { relay.Run(ctx); close(done) }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		counts, _ := m.collect(t)
		if counts["error"] >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("errors = %v", counts)
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
	if _, backlog := m.collect(t); backlog == nil || *backlog != 3 {
		t.Fatalf("backlog = %s", deref(backlog))
	}
}

// test_control_events.py::test_relay_run_publishes_and_survives_errors
func TestRelayRunPublishesAndSurvivesErrors(t *testing.T) {
	pool := newDB(t)
	js := connectJS(t, newNATS(t))
	addEvents(t, pool, 3)
	var mu sync.Mutex
	calls := 0
	flaky := func(context.Context) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls == 1 {
			return false, errors.New("unavailable")
		}
		return true, nil
	}
	relay, m := relayFor(t, pool, js, streamName(), flaky)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { relay.Run(ctx); close(done) }()
	deadline := time.Now().Add(15 * time.Second)
	for unpublished(t, pool) > 0 {
		if time.Now().After(deadline) {
			t.Fatal("rows were not published")
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	<-done
	if counts, _ := m.collect(t); !reflect.DeepEqual(counts, map[string]int64{"error": 1, "published": 3}) {
		t.Fatalf("counts = %v", counts)
	}
}

func whole(v any) *int64 {
	f, ok := v.(float64)
	if !ok {
		return nil
	}
	n := int64(f)
	return &n
}

func shape(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := map[string]any{}
		for key, item := range v {
			out[key] = shape(item)
		}
		return out
	case []any:
		if len(v) > 0 {
			if _, ok := v[0].(map[string]any); ok {
				return []any{shape(v[0])}
			}
		}
	}
	return nil
}

// test_control_events.py::test_contract_examples_match_published_envelopes
// (envelope part: the relay publishes each contract example with the same keys).
func TestContractExamplesMatchPublishedEnvelopes(t *testing.T) {
	pool := newDB(t)
	var cases []map[string]any
	if err := json.Unmarshal(repoFile(t, "contracts", "testdata", "control_event_cases.json"), &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) != 5 {
		t.Fatalf("%d cases", len(cases))
	}
	for _, c := range cases {
		data, _ := json.Marshal(c["data"])
		mustExec(t, pool, `
            INSERT INTO jammy.control_events
                (event_type, site_id, instruction_id, generation, epoch, data)
            VALUES ($1, $2, $3, $4, $5, $6::jsonb)
            `, c["event_type"], c["site_id"], c["instruction_id"], whole(c["generation"]), whole(c["epoch"]), string(data))
	}
	published := map[string]any{}
	js := fakeJS{publish: func(msg *nats.Msg) error {
		var message map[string]any
		if err := json.Unmarshal(msg.Data, &message); err != nil {
			return err
		}
		published[message["event_type"].(string)] = shape(message)
		return nil
	}}
	relay, _ := relayFor(t, pool, js, "unused", nil)
	if _, err := relay.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{}
	for _, c := range cases {
		want[c["event_type"].(string)] = shape(c)
	}
	if !reflect.DeepEqual(published, want) {
		t.Fatalf("published %v\nwant %v", published, want)
	}
}

// test_control_events.py::test_relay_stops_batch_when_lease_is_lost
func TestRelayStopsBatchWhenLeaseIsLost(t *testing.T) {
	pool := newDB(t)
	addEvents(t, pool, 3)
	var sent []string
	js := fakeJS{publish: func(msg *nats.Msg) error {
		var message map[string]any
		if err := json.Unmarshal(msg.Data, &message); err != nil {
			return err
		}
		sent = append(sent, message["instruction_id"].(string))
		return nil
	}}
	untilFirstPublish := func(context.Context) (bool, error) { return len(sent) == 0, nil }
	relay, m := relayFor(t, pool, js, "unused", untilFirstPublish)
	published, more, err := relay.publishOnce(context.Background())
	if err != nil || more || published != 1 {
		t.Fatalf("publishOnce = %d, %v, %v", published, more, err)
	}
	if !slices.Equal(sent, []string{"instruction-0"}) || unpublished(t, pool) != 2 {
		t.Fatalf("sent %v, unpublished %d", sent, unpublished(t, pool))
	}
	if counts, _ := m.collect(t); !reflect.DeepEqual(counts, map[string]int64{"published": 1}) {
		t.Fatalf("counts = %v", counts)
	}
}

// test_control_events.py::test_blocked_publish_does_not_block_dispatch (relay
// part): a publish that never returns holds no row locks, so state changes and
// new events still commit.
func TestBlockedPublishDoesNotBlockWrites(t *testing.T) {
	pool := newDB(t)
	addEvents(t, pool, 1)
	publishing := make(chan struct{})
	release := make(chan struct{})
	js := fakeJS{publish: func(*nats.Msg) error {
		close(publishing)
		<-release
		return errors.New("released")
	}}
	relay, _ := relayFor(t, pool, js, "unused", nil)
	done := make(chan error, 1)
	go func() { _, err := relay.RunOnce(context.Background()); done <- err }()
	<-publishing
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "UPDATE jammy.control_events SET data = '{}'"); err != nil {
			return err
		}
		return Record(ctx, tx, Event{Type: RankingUpdated, SiteID: "site-a"})
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
		t.Fatal("publish returned early")
	default:
	}
	close(release)
	if err := <-done; err == nil {
		t.Fatal("want publish error")
	}
}

func TestEnsureStreamDoesNotOverwriteExistingStream(t *testing.T) {
	pool := newDB(t)
	js := connectJS(t, newNATS(t))
	ctx := context.Background()
	stream := streamName()
	existing := jetstream.StreamConfig{
		Name:     stream,
		Subjects: []string{"jammy.control." + stream + ".>"},
		MaxAge:   2 * time.Hour,
		MaxBytes: 2 * 1024 * 1024,
		Replicas: 1,
		Discard:  jetstream.DiscardOld,
	}
	if _, err := js.CreateStream(ctx, existing); err != nil {
		t.Fatal(err)
	}

	relay, _ := relayFor(t, pool, js, stream, nil)
	if err := relay.EnsureStream(ctx); err != nil {
		t.Fatalf("EnsureStream: %v", err)
	}
	info, err := js.Stream(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	actual := info.CachedInfo().Config
	if actual.MaxAge != existing.MaxAge || actual.MaxBytes != existing.MaxBytes || actual.Discard != existing.Discard {
		t.Fatalf("existing stream was modified: got %+v, want %+v", actual, existing)
	}

	mismatch := streamName()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     mismatch,
		Subjects: []string{"other.subject"},
	}); err != nil {
		t.Fatal(err)
	}
	badRelay, _ := relayFor(t, pool, js, mismatch, nil)
	if err := badRelay.EnsureStream(ctx); err == nil {
		t.Fatal("expected error for existing stream missing control subject")
	}
}

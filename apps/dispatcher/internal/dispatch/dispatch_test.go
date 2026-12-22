package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease/leasetest"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/testdb"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

// setup returns a database with one fresh solar asset producing 40 kW.
func setup(t *testing.T) *pgxpool.Pool {
	t.Helper()
	_, pool := testdb.New(t)
	exec(t, pool, "INSERT INTO jammy.assets VALUES ('solar-1','tenant-a','solar',100.000)")
	exec(t, pool, "INSERT INTO jammy.latest_state VALUES ('solar-1','solar',40,now(),now())")
	return pool
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func insertInstruction(t *testing.T, pool *pgxpool.Pool, target string, body []byte) string {
	t.Helper()
	id := uuid.NewString()
	exec(t, pool, `INSERT INTO jammy.instructions
		(instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source)
		VALUES ($1, $2, $3, $4::numeric, now() - interval '5 minutes', now() + interval '10 minutes', 'accepted', 'https')`,
		id, body, fmt.Sprintf("%064d", 0), target)
	// received_at orders claims; keep insertion order distinct.
	time.Sleep(2 * time.Millisecond)
	return id
}

type commandRow struct{ id, status string }

func statuses(t *testing.T, pool *pgxpool.Pool, id string) ([]commandRow, string) {
	t.Helper()
	ctx := context.Background()
	rows, err := pool.Query(ctx, "SELECT command_id::text, status FROM jammy.commands WHERE instruction_id=$1 ORDER BY asset_id", id)
	if err != nil {
		t.Fatal(err)
	}
	var commands []commandRow
	for rows.Next() {
		var c commandRow
		if err := rows.Scan(&c.id, &c.status); err != nil {
			t.Fatal(err)
		}
		commands = append(commands, c)
	}
	var status string
	if err := pool.QueryRow(ctx, "SELECT status FROM jammy.instructions WHERE instruction_id=$1", id).Scan(&status); err != nil {
		t.Fatal(err)
	}
	return commands, status
}

type sent map[string]any

// recorder collects gateway requests across handler goroutines.
type recorder struct {
	mu   sync.Mutex
	seen []sent
}

func (r *recorder) add(body sent) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, body)
	return len(r.seen)
}

func (r *recorder) all() []sent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sent(nil), r.seen...)
}

// gateway serves POST /v1/commands with handle's status code.
func gateway(t *testing.T, handle func(sent, http.Header) int) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/commands" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected request %s %s %v", r.Method, r.URL.Path, r.Header)
		}
		var body sent
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		w.WriteHeader(handle(body, r.Header))
	}))
	t.Cleanup(server.Close)
	return server
}

func acquire(t *testing.T, pool *pgxpool.Pool, holder string) *leader.Leader {
	t.Helper()
	l := leader.New(pool, "dispatcher", holder)
	if _, ok, err := l.TryAcquire(context.Background()); err != nil || !ok {
		t.Fatalf("acquire %v %v", ok, err)
	}
	t.Cleanup(func() { l.Release(context.Background(), 0) })
	return l
}

func TestDispatchSendsAndRecordsAck(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	id := insertInstruction(t, pool, "25.000", []byte("{}"))
	ld := acquire(t, pool, "a")
	rec := &recorder{}
	server := gateway(t, func(body sent, _ http.Header) int {
		rec.add(body)
		return http.StatusOK
	})
	d := newDispatcher(t, Options{GatewayURL: server.URL + "/", Leader: ld, CommandTimeout: 10 * time.Second, MaxAge: 120 * time.Second})
	if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("dispatch %v %v", claimed, err)
	}
	seen := rec.all()
	commands, status := statuses(t, pool, id)
	if len(seen) != 1 || len(commands) != 1 || commands[0] != (commandRow{seen[0]["command_id"].(string), "acked"}) || status != "dispatched" {
		t.Fatalf("seen %v commands %v status %s", seen, commands, status)
	}
	var validUntil time.Time
	if err := pool.QueryRow(ctx, "SELECT valid_until FROM jammy.instructions WHERE instruction_id=$1", id).Scan(&validUntil); err != nil {
		t.Fatal(err)
	}
	want := sent{"command_id": seen[0]["command_id"], "instruction_id": id, "asset_id": "solar-1", "reduction_kw": "25.000",
		"generation": float64(ld.Generation()), "epoch": float64(0), "valid_until": isoformat(validUntil)}
	if fmt.Sprint(seen[0]) != fmt.Sprint(want) {
		t.Fatalf("sent %v, want %v", seen[0], want)
	}
	if claimed, err := d.DispatchOne(ctx, ctx, ctx); claimed || err != nil {
		t.Fatalf("second dispatch %v %v", claimed, err)
	}
}

func TestTerminalStatuses(t *testing.T) {
	for _, tc := range []struct {
		code int // 0 = time out
		want string
	}{{0, "timeout"}, {http.StatusConflict, "stale_epoch"}, {http.StatusInternalServerError, "error"}} {
		t.Run(tc.want, func(t *testing.T) {
			ctx := context.Background()
			pool := setup(t)
			id := insertInstruction(t, pool, "25.000", []byte("{}"))
			ld := acquire(t, pool, "a")
			var calls atomic.Int32
			server := gateway(t, func(sent, http.Header) int {
				calls.Add(1)
				if tc.code == 0 {
					time.Sleep(1500 * time.Millisecond)
					return http.StatusOK
				}
				return tc.code
			})
			d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: ld, CommandTimeout: 500 * time.Millisecond, MaxAge: 120 * time.Second})
			if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
				t.Fatalf("dispatch %v %v", claimed, err)
			}
			if claimed, err := d.DispatchOne(ctx, ctx, ctx); claimed || err != nil {
				t.Fatalf("second dispatch %v %v", claimed, err)
			}
			commands, status := statuses(t, pool, id)
			if len(commands) != 1 || commands[0].status != tc.want || status != "partially_dispatched" || calls.Load() != 1 {
				t.Fatalf("commands %v status %s calls %d", commands, status, calls.Load())
			}
		})
	}
}

func TestNoDuplicateCommandsOnLeaderSwitch(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	id := insertInstruction(t, pool, "25.000", []byte("{}"))
	first := acquire(t, pool, "a")
	second := leader.New(pool, "dispatcher", "b")
	t.Cleanup(func() { second.Release(ctx, 0) })
	rec := &recorder{}
	server := gateway(t, func(body sent, _ http.Header) int {
		if rec.add(body) == 1 {
			first.Release(ctx, 0)
			if _, ok, err := second.TryAcquire(ctx); err != nil || !ok {
				t.Errorf("second acquire %v %v", ok, err)
			}
		}
		return http.StatusOK
	})
	opts := Options{GatewayURL: server.URL, CommandTimeout: 10 * time.Second, MaxAge: 120 * time.Second}
	opts.Leader = first
	if claimed, err := newDispatcher(t, opts).DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("first dispatch %v %v", claimed, err)
	}
	opts.Leader = second
	if claimed, err := newDispatcher(t, opts).DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("second dispatch %v %v", claimed, err)
	}
	seen := rec.all()
	if len(seen) != 2 || seen[0]["command_id"] != seen[1]["command_id"] || seen[0]["generation"].(float64)+1 != seen[1]["generation"].(float64) {
		t.Fatalf("seen %v", seen)
	}
	commands, status := statuses(t, pool, id)
	if len(commands) != 1 || commands[0].status != "acked" || status != "dispatched" {
		t.Fatalf("commands %v status %s", commands, status)
	}
}

func TestLeaseLostStopsSending(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	id := insertInstruction(t, pool, "25.000", []byte("{}"))
	ld := acquire(t, pool, "a")
	server := gateway(t, func(sent, http.Header) int {
		t.Error("an inactive lease must prevent command sends")
		return http.StatusOK
	})
	l := lease.New(&leasetest.Table{}, leaseOptions("site-a", newClock(100)))
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: ld, Lease: l, CommandTimeout: time.Second})
	if claimed, err := d.DispatchOne(ctx, ctx, ctx); claimed || err != nil {
		t.Fatalf("dispatch %v %v", claimed, err)
	}
	if commands, status := statuses(t, pool, id); len(commands) != 0 || status != "accepted" {
		t.Fatalf("commands %v status %s", commands, status)
	}
}

func TestExpirePreservesTerminal(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	expected := map[string]string{}
	for _, status := range []string{"accepted", "dispatching", "dispatched", "partially_dispatched", "expired"} {
		id := insertInstruction(t, pool, "25.000", []byte("{}"))
		exec(t, pool, "UPDATE jammy.instructions SET status=$1, valid_until=now() - interval '1 minute' WHERE instruction_id=$2", status, id)
		expected[id] = status
		if status == "accepted" || status == "dispatching" {
			expected[id] = "expired"
		}
	}
	expected[insertInstruction(t, pool, "25.000", []byte("{}"))] = "accepted"
	d := newDispatcher(t, Options{Leader: acquire(t, pool, "a")})
	if err := d.Expire(ctx); err != nil {
		t.Fatal(err)
	}
	for id, want := range expected {
		if _, got := statuses(t, pool, id); got != want {
			t.Fatalf("%s: %s, want %s", id, got, want)
		}
	}
}

func TestAllocationIgnoresStaleState(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	id := insertInstruction(t, pool, "25.000", []byte("{}"))
	exec(t, pool, "UPDATE jammy.latest_state SET event_time = now() - interval '121 seconds'")
	server := gateway(t, func(sent, http.Header) int {
		t.Error("stale measurements must contribute zero")
		return http.StatusOK
	})
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: acquire(t, pool, "a"), CommandTimeout: time.Second, MaxAge: 120 * time.Second})
	if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("dispatch %v %v", claimed, err)
	}
	if commands, status := statuses(t, pool, id); len(commands) != 0 || status != "partially_dispatched" {
		t.Fatalf("commands %v status %s", commands, status)
	}
}

func TestAllocationSplitsAcrossRoutingKeys(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	exec(t, pool, "INSERT INTO jammy.assets VALUES ('solar-2','tenant-a','solar',100), ('solar-3','tenant-a','solar',100)")
	exec(t, pool, "INSERT INTO jammy.latest_state VALUES ('solar-2','solar',0.29,now(),now()), ('solar-3','solar',60,now(),now())")
	id := insertInstruction(t, pool, "0.290", []byte(`{"routing_keys":["solar-2","x\u0000"]}`))
	rec := &recorder{}
	server := gateway(t, func(body sent, _ http.Header) int { rec.add(body); return http.StatusOK })
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: acquire(t, pool, "a"), CommandTimeout: time.Second, MaxAge: 120 * time.Second})
	if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("dispatch %v %v", claimed, err)
	}
	// 0.29 kW must become exactly 290 milli-kW, not 289 from float rounding.
	seen := rec.all()
	if len(seen) != 1 || seen[0]["asset_id"] != "solar-2" || seen[0]["reduction_kw"] != "0.290" {
		t.Fatalf("seen %v", seen)
	}
	if _, status := statuses(t, pool, id); status != "dispatched" {
		t.Fatalf("status %s", status)
	}
}

func TestNulRoutingKeyRowDoesNotBlockLoop(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	unreadable := insertInstruction(t, pool, "25.000", []byte("not json"))
	nul := insertInstruction(t, pool, "25.000", []byte(`{"routing_keys":["solar\u0000-1"]}`))
	normal := insertInstruction(t, pool, "25.000", []byte("{}"))
	rec := &recorder{}
	server := gateway(t, func(body sent, _ http.Header) int { rec.add(body); return http.StatusOK })
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: acquire(t, pool, "a"), CommandTimeout: time.Second, MaxAge: 120 * time.Second})
	for range 3 {
		if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
			t.Fatalf("dispatch %v %v", claimed, err)
		}
	}
	for _, id := range []string{unreadable, nul} {
		if commands, status := statuses(t, pool, id); len(commands) != 0 || status != "partially_dispatched" {
			t.Fatalf("%s: commands %v status %s", id, commands, status)
		}
	}
	seen := rec.all()
	if _, status := statuses(t, pool, normal); status != "dispatched" || len(seen) != 1 || seen[0]["instruction_id"] != normal {
		t.Fatalf("normal status %s seen %v", status, seen)
	}
}

// manyAssets replaces the single asset with n assets of equal output.
func manyAssets(t *testing.T, pool *pgxpool.Pool, n int) {
	t.Helper()
	exec(t, pool, "DELETE FROM jammy.latest_state")
	exec(t, pool, "DELETE FROM jammy.assets")
	for i := range n {
		asset := fmt.Sprintf("solar-%02d", i)
		exec(t, pool, "INSERT INTO jammy.assets VALUES ($1,'tenant-a','solar',100)", asset)
		exec(t, pool, "INSERT INTO jammy.latest_state VALUES ($1,'solar',10,now(),now())", asset)
	}
}

// blockingGateway holds every request until release is closed.
func blockingGateway(t *testing.T) (*httptest.Server, chan struct{}, *atomic.Int32, chan struct{}) {
	t.Helper()
	var calls atomic.Int32
	arrived := make(chan struct{}, 100)
	release := make(chan struct{})
	server := gateway(t, func(sent, http.Header) int {
		calls.Add(1)
		arrived <- struct{}{}
		<-release
		return http.StatusOK
	})
	return server, arrived, &calls, release
}

func TestConcurrentSendStopsOnFence(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	manyAssets(t, pool, 20)
	id := insertInstruction(t, pool, "200.000", []byte("{}"))
	ld := acquire(t, pool, "a")
	clock := newClock(100)
	l := lease.New(&leasetest.Table{}, leaseOptions("site-a", clock))
	server, arrived, calls, release := blockingGateway(t)
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: ld, Lease: l, SiteID: "site-a", Clock: clock.Now,
		CommandTimeout: 10 * time.Second, MaxAge: 120 * time.Second})
	if err := d.RenewLease(ctx); err != nil || !d.ActiveLease(ctx).Active {
		t.Fatalf("renew %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := d.DispatchOne(ctx, ctx, ctx)
		done <- err
	}()
	for range sendConcurrency {
		<-arrived
	}
	clock.Advance(11 * time.Second)
	if err := d.FenceIfStale(ctx); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if calls.Load() != sendConcurrency {
		t.Fatalf("sent %d commands, want %d", calls.Load(), sendConcurrency)
	}
	commands, status := statuses(t, pool, id)
	if status != "dispatching" || len(commands) != 20 {
		t.Fatalf("status %s commands %d", status, len(commands))
	}
	for _, c := range commands {
		if c.status != "pending" {
			t.Fatalf("fenced leader recorded %v", c)
		}
	}
}

func TestStopFinishesInflightSends(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	manyAssets(t, pool, 10)
	id := insertInstruction(t, pool, "100.000", []byte("{}"))
	ld := acquire(t, pool, "a")
	server, arrived, calls, release := blockingGateway(t)
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: ld, CommandTimeout: 10 * time.Second, MaxAge: 120 * time.Second})
	stop, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := d.DispatchOne(ctx, stop, ctx)
		done <- err
	}()
	for range sendConcurrency {
		<-arrived
	}
	cancel()
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	commands, status := statuses(t, pool, id)
	acked := 0
	for _, c := range commands {
		if c.status == "acked" {
			acked++
		}
	}
	if calls.Load() != sendConcurrency || acked != sendConcurrency || status != "dispatching" {
		t.Fatalf("calls %d acked %d status %s", calls.Load(), acked, status)
	}
	// The next leader cycle sends the rest and finalizes.
	if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("resume %v %v", claimed, err)
	}
	if _, status := statuses(t, pool, id); status != "dispatched" || calls.Load() != 10 {
		t.Fatalf("status %s calls %d", status, calls.Load())
	}
}

func TestSendClientSpanTraceparent(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	var mu sync.Mutex
	var headers []http.Header
	server := gateway(t, func(_ sent, h http.Header) int {
		mu.Lock()
		defer mu.Unlock()
		headers = append(headers, h.Clone())
		if len(headers) == 1 {
			return http.StatusOK
		}
		return http.StatusServiceUnavailable
	})
	ctx := context.Background()
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: &fakeLeader{gen: 1}, CommandTimeout: time.Second})
	d.rankingFence = func(context.Context, leader.DB, int64, int64) error { return nil }
	inst := &claimed{id: uuid.NewString(), validUntil: time.Now().Add(5 * time.Minute)}
	cmd := command{id: uuid.NewString(), assetID: "solar-1", reductionKW: "12.500"}
	for range 2 {
		if ok, err := d.send(ctx, ctx, inst, cmd, 1, 0); !ok || err != nil {
			t.Fatalf("send %v %v", ok, err)
		}
	}
	spans := exporter.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("spans %d", len(spans))
	}
	okSpan, errSpan := spans[0], spans[1]
	attrs := map[string]string{}
	for _, kv := range okSpan.Attributes {
		attrs[string(kv.Key)] = kv.Value.String()
	}
	if okSpan.Name != "POST /v1/commands" || okSpan.SpanKind != trace.SpanKindClient ||
		attrs["http.request.method"] != "POST" || attrs["url.full"] != server.URL+"/v1/commands" || attrs["http.response.status_code"] != "200" {
		t.Fatalf("span %s %v %v", okSpan.Name, okSpan.SpanKind, attrs)
	}
	sc := okSpan.SpanContext
	want := fmt.Sprintf("00-%s-%s-%s", sc.TraceID(), sc.SpanID(), sc.TraceFlags())
	mu.Lock()
	got := headers[0].Get("traceparent")
	mu.Unlock()
	if got != want {
		t.Fatalf("traceparent %q, want %q", got, want)
	}
	if errSpan.Status.Code != codes.Error {
		t.Fatalf("5xx span status %v", errSpan.Status)
	}
}

func TestIsoformat(t *testing.T) {
	for in, want := range map[time.Time]string{
		time.Date(2026, 11, 23, 2, 0, 0, 0, time.UTC):                       "2026-11-23T02:00:00+00:00",
		time.Date(2026, 11, 23, 2, 0, 0, 1500, time.UTC):                    "2026-11-23T02:00:00.000001+00:00",
		time.Date(2026, 11, 23, 11, 0, 0, 0, time.FixedZone("KST", 9*3600)): "2026-11-23T02:00:00+00:00",
	} {
		if got := isoformat(in); got != want {
			t.Fatalf("isoformat(%v)=%q want %q", in, got, want)
		}
	}
}

// A cycle deadline that expires while the gateway is answering must not lose the
// result, because an unrecorded command is sent again.
func TestResultRecordedAfterCycleDeadline(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	id := insertInstruction(t, pool, "25.000", []byte("{}"))
	ld := acquire(t, pool, "a")
	server := gateway(t, func(sent, http.Header) int {
		time.Sleep(1500 * time.Millisecond)
		return http.StatusOK
	})
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: ld, CommandTimeout: 10 * time.Second, MaxAge: 120 * time.Second})
	cycle, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, _ = d.DispatchOne(cycle, ctx, ctx)
	commands, _ := statuses(t, pool, id)
	if len(commands) != 1 || commands[0].status != "acked" {
		t.Fatalf("commands %v", commands)
	}
}

// The deadline passes while a full set of sends is in flight and more commands wait.
func TestCycleDeadlineRecordsEveryPostedCommand(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	for i := 2; i <= 20; i++ {
		id := fmt.Sprintf("solar-%d", i)
		exec(t, pool, "INSERT INTO jammy.assets VALUES ($1,'tenant-a','solar',100.000)", id)
		exec(t, pool, "INSERT INTO jammy.latest_state VALUES ($1,'solar',40,now(),now())", id)
	}
	id := insertInstruction(t, pool, "500.000", []byte("{}"))
	ld := acquire(t, pool, "a")
	rec := &recorder{}
	server := gateway(t, func(body sent, _ http.Header) int {
		n := rec.add(body)
		time.Sleep(time.Second + time.Duration(n%8)*100*time.Millisecond)
		return http.StatusOK
	})
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: ld, CommandTimeout: 10 * time.Second, MaxAge: 120 * time.Second})
	cycle, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if claimed, err := d.DispatchOne(cycle, ctx, ctx); !claimed || err != nil {
		t.Fatalf("dispatch %v %v", claimed, err)
	}
	acked := func() (n, total int) {
		commands, _ := statuses(t, pool, id)
		for _, c := range commands {
			if c.status == "acked" {
				n++
			}
		}
		return n, len(commands)
	}
	posted := len(rec.all())
	if n, total := acked(); total != 20 || n != posted || posted == 0 || ld.Generation() == 0 {
		t.Fatalf("commands %d posted %d acked %d generation %d", total, posted, n, ld.Generation())
	}
	// The next cycle sends only what was never posted.
	if _, err := d.DispatchOne(ctx, ctx, ctx); err != nil {
		t.Fatal(err)
	}
	seen := map[any]bool{}
	for _, body := range rec.all() {
		if seen[body["command_id"]] {
			t.Fatalf("command %v sent twice", body["command_id"])
		}
		seen[body["command_id"]] = true
	}
	if n, _ := acked(); n != 20 || len(seen) != 20 {
		t.Fatalf("acked %d sent %d", n, len(seen))
	}
}

package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease/leasetest"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// captureLogs routes the default slog logger to JSON records for the test.
func captureLogs(t *testing.T) func() []map[string]any {
	t.Helper()
	out := &lockedBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return func() []map[string]any {
		out.mu.Lock()
		defer out.mu.Unlock()
		var records []map[string]any
		for _, line := range strings.Split(strings.TrimSpace(out.buf.String()), "\n") {
			if line == "" {
				continue
			}
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("log line %q: %v", line, err)
			}
			records = append(records, record)
		}
		return records
	}
}

func findLog(records []map[string]any, msg string) map[string]any {
	for _, r := range records {
		if r["msg"] == msg {
			return r
		}
	}
	return nil
}

func testMeter() (*sdkmetric.ManualReader, *sdkmetric.MeterProvider) {
	reader := sdkmetric.NewManualReader()
	return reader, sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
}

// counter sums the counter points of name whose attributes include want.
func counter(t *testing.T, reader *sdkmetric.ManualReader, name string, want map[string]string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if m.Name != name || !ok {
				continue
			}
			for _, point := range sum.DataPoints {
				match := true
				for k, v := range want {
					if got, found := point.Attributes.Value(attribute.Key(k)); !found || got.AsString() != v {
						match = false
					}
				}
				if match {
					total += point.Value
				}
			}
		}
	}
	return total
}

func TestFailedCommandPostLogsAndCountsReason(t *testing.T) {
	for _, tc := range []struct {
		name, result, reason string
		code                 int // 0 = drop the connection
	}{
		{"5xx", "error", "5xx", http.StatusServiceUnavailable},
		{"4xx", "error", "4xx", http.StatusBadRequest},
		{"stale", "stale_epoch", "4xx", http.StatusConflict},
		{"transport", "error", "transport", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			logs := captureLogs(t)
			reader, provider := testMeter()
			pool := setup(t)
			id := insertInstruction(t, pool, "25.000", []byte("{}"))
			ld := acquire(t, pool, "a")
			var server *httptest.Server
			if tc.code == 0 {
				server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					conn, _, _ := w.(http.Hijacker).Hijack()
					_ = conn.Close()
				}))
				t.Cleanup(server.Close)
			} else {
				server = gateway(t, func(sent, http.Header) int { return tc.code })
			}
			d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: ld, CommandTimeout: 5 * time.Second,
				MaxAge: 120 * time.Second, Meter: provider.Meter("test")})
			if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
				t.Fatalf("dispatch %v %v", claimed, err)
			}
			commands, _ := statuses(t, pool, id)
			rec := findLog(logs(), "Command send failed")
			if rec == nil || rec["level"] != "WARN" || rec["instruction_id"] != id || rec["command_id"] != commands[0].id ||
				rec["asset_id"] != "solar-1" || rec["result"] != tc.result || rec["reason"] != tc.reason {
				t.Fatalf("log %v", rec)
			}
			if tc.code != 0 && rec["status_code"] != float64(tc.code) {
				t.Fatalf("status_code %v", rec["status_code"])
			}
			if n := counter(t, reader, "jammy_dispatcher_commands", map[string]string{"result": tc.result, "reason": tc.reason}); n != 1 {
				t.Fatalf("commands{result=%s,reason=%s} %d", tc.result, tc.reason, n)
			}
		})
	}
}

func TestAckedCommandPostLogsNoWarning(t *testing.T) {
	ctx := context.Background()
	logs := captureLogs(t)
	pool := setup(t)
	insertInstruction(t, pool, "25.000", []byte("{}"))
	server := gateway(t, func(sent, http.Header) int { return http.StatusOK })
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: acquire(t, pool, "a"), CommandTimeout: 5 * time.Second, MaxAge: 120 * time.Second})
	if _, err := d.DispatchOne(ctx, ctx, ctx); err != nil {
		t.Fatal(err)
	}
	if rec := findLog(logs(), "Command send failed"); rec != nil {
		t.Fatalf("unexpected log %v", rec)
	}
}

func TestFinalizeAndExpireLogInstructionTransitions(t *testing.T) {
	ctx := context.Background()
	logs := captureLogs(t)
	pool := setup(t)
	id := insertInstruction(t, pool, "25.000", []byte("{}"))
	server := gateway(t, func(sent, http.Header) int { return http.StatusOK })
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: acquire(t, pool, "a"), CommandTimeout: 5 * time.Second, MaxAge: 120 * time.Second})
	if _, err := d.DispatchOne(ctx, ctx, ctx); err != nil {
		t.Fatal(err)
	}
	rec := findLog(logs(), "Instruction finalized")
	if rec == nil || rec["level"] != "INFO" || rec["instruction_id"] != id || rec["status"] != "dispatched" {
		t.Fatalf("finalized log %v", rec)
	}

	late := insertInstruction(t, pool, "25.000", []byte("{}"))
	exec(t, pool, "UPDATE jammy.instructions SET valid_until = now() - interval '1 minute' WHERE instruction_id=$1", late)
	if err := d.Expire(ctx); err != nil {
		t.Fatal(err)
	}
	rec = findLog(logs(), "Instruction expired")
	if rec == nil || rec["level"] != "INFO" || rec["instruction_id"] != late || rec["status"] != "expired" || rec["previous_status"] != "accepted" {
		t.Fatalf("expired log %v", rec)
	}
	// Nothing left to expire: no further line.
	before := len(logs())
	if err := d.Expire(ctx); err != nil {
		t.Fatal(err)
	}
	if len(logs()) != before {
		t.Fatalf("idle Expire logged: %v", logs()[before:])
	}
}

func TestPartiallyDispatchedFinalizeLogsStatus(t *testing.T) {
	ctx := context.Background()
	logs := captureLogs(t)
	pool := setup(t)
	id := insertInstruction(t, pool, "25.000", []byte("{}"))
	server := gateway(t, func(sent, http.Header) int { return http.StatusServiceUnavailable })
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: acquire(t, pool, "a"), CommandTimeout: 5 * time.Second, MaxAge: 120 * time.Second})
	if _, err := d.DispatchOne(ctx, ctx, ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := d.DispatchOne(ctx, ctx, ctx); err != nil { // finalize after a failed send needs a second pass
		t.Fatal(err)
	}
	rec := findLog(logs(), "Instruction finalized")
	if rec == nil || rec["instruction_id"] != id || rec["status"] != "partially_dispatched" {
		t.Fatalf("log %v", rec)
	}
}

func TestLeaseTransitionsLoggedAndCounted(t *testing.T) {
	ctx := context.Background()
	logs := captureLogs(t)
	reader, provider := testMeter()
	clock := newClock(100)
	table := &leasetest.Table{}
	l := lease.New(table, leaseOptions("site-a", clock))
	fl := &fakeLeader{gen: 3}
	d := newDispatcher(t, Options{Leader: fl, Lease: l, SiteID: "site-a", Clock: clock.Now, Meter: provider.Meter("test")})

	if err := d.RenewLease(ctx); err != nil || !d.ActiveLease(ctx).Active {
		t.Fatalf("first renewal: %v", err)
	}
	rec := findLog(logs(), "Site lease acquired")
	if rec == nil || rec["level"] != "INFO" || rec["epoch"] != float64(1) || rec["generation"] != float64(3) {
		t.Fatalf("acquired log %v", rec)
	}
	if err := d.RenewLease(ctx); err != nil { // steady renewal logs nothing more
		t.Fatal(err)
	}
	if n := counter(t, reader, "jammy_dispatcher_leader_transitions", map[string]string{"kind": "lease_acquired"}); n != 1 {
		t.Fatalf("lease_acquired %d", n)
	}

	// The renewal goes stale: the fence loop publishes a fence and gives up leadership.
	clock.Advance(11 * time.Second)
	if err := d.FenceIfStale(ctx); err != nil {
		t.Fatal(err)
	}
	rec = findLog(logs(), "Site lease fenced")
	if rec == nil || rec["level"] != "WARN" || rec["epoch"] != float64(1) || rec["generation"] != float64(3) {
		t.Fatalf("fenced log %v", rec)
	}
	if n := counter(t, reader, "jammy_dispatcher_leader_transitions", map[string]string{"kind": "lease_fenced"}); n != 1 {
		t.Fatalf("lease_fenced %d", n)
	}
}

func TestLeaseLostLoggedAndCounted(t *testing.T) {
	ctx := context.Background()
	logs := captureLogs(t)
	reader, provider := testMeter()
	clock := newClock(100)
	table := &leasetest.Table{}
	table.Put(&leasetest.Item{Holder: "site-b", Epoch: 5, ExpiresAt: farFuture})
	l := lease.New(table, leaseOptions("site-a", clock))
	fl := &fakeLeader{gen: 2}
	d := newDispatcher(t, Options{Leader: fl, Lease: l, SiteID: "site-a", Clock: clock.Now, Meter: provider.Meter("test")})
	if err := d.RenewLease(ctx); err != nil {
		t.Fatal(err)
	}
	rec := findLog(logs(), "Site lease lost")
	if rec == nil || rec["level"] != "WARN" || rec["epoch"] != float64(5) || rec["generation"] != float64(2) {
		t.Fatalf("lost log %v", rec)
	}
	if n := counter(t, reader, "jammy_dispatcher_leader_transitions", map[string]string{"kind": "lease_lost"}); n != 1 {
		t.Fatalf("lease_lost %d", n)
	}
}

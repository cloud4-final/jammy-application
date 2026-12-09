package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/compliance"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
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

func TestCycleExpireErrorKeepsLeadership(t *testing.T) {
	ctx := context.Background()
	logs := captureLogs(t)
	ld := &fakeLeader{acquire: func() (int64, bool, error) { return 1, true, nil }}
	d := &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) { return false, nil },
		expireErr: errors.New("expire statement timeout")}
	l, reader := testLoop(t, ld, d)
	l.cycle(ctx, ctx)
	if ld.releases != 0 || ld.Generation() != 1 {
		t.Fatalf("releases %d generation %d, want leadership kept", ld.releases, ld.Generation())
	}
	if g := gauges(t, reader); g != [2]int64{1, 1} {
		t.Fatalf("gauges %v, want leader and lease still 1", g)
	}
	if n := counter(t, reader, "jammy_dispatcher_cycle_errors", map[string]string{"stage": "expire"}); n != 1 {
		t.Fatalf("cycle_errors{stage=expire} %d", n)
	}
	rec := findLog(logs(), "Dispatch cycle failed")
	if rec == nil || rec["level"] != "WARN" || rec["stage"] != "expire" || rec["error"] != "expire statement timeout" {
		t.Fatalf("log %v", rec)
	}
	l.cycle(ctx, ctx)
	if d.expired != 2 {
		t.Fatalf("next cycle did not run: expired %d", d.expired)
	}
}

func TestCycleRankingAndComplianceErrorsKeepLeadership(t *testing.T) {
	ctx := context.Background()
	ld := &fakeLeader{acquire: func() (int64, bool, error) { return 1, true, nil }}
	d := &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) { return false, nil },
		refreshErr: errors.New("ranking failed")}
	l, reader := testLoop(t, ld, d)
	l.cycle(ctx, ctx)
	d.refreshErr = nil
	l.compliance = func(context.Context, leader.DB) (compliance.Verdicts, error) {
		return compliance.Verdicts{}, errors.New("compliance failed")
	}
	l.cycle(ctx, ctx)
	if ld.releases != 0 {
		t.Fatalf("releases %d", ld.releases)
	}
	for _, stage := range []string{"ranking", "compliance"} {
		if n := counter(t, reader, "jammy_dispatcher_cycle_errors", map[string]string{"stage": stage}); n != 1 {
			t.Fatalf("cycle_errors{stage=%s} %d", stage, n)
		}
	}
}

func TestCycleNotLeaderFromComplianceReleases(t *testing.T) {
	ctx := context.Background()
	ld := &fakeLeader{acquire: func() (int64, bool, error) { return 1, true, nil }}
	d := &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) { return false, nil }}
	l, reader := testLoop(t, ld, d)
	l.compliance = func(context.Context, leader.DB) (compliance.Verdicts, error) {
		return compliance.Verdicts{}, errors.Join(errors.New("tx"), leader.ErrNotLeader)
	}
	l.cycle(ctx, ctx)
	if ld.releases != 1 {
		t.Fatalf("releases %d, want 1", ld.releases)
	}
	if g := gauges(t, reader); g != [2]int64{0, 0} {
		t.Fatalf("gauges %v", g)
	}
}

func TestCycleLockNotHeldReleases(t *testing.T) {
	ctx := context.Background()
	ld := &fakeLeader{acquire: func() (int64, bool, error) { return 1, true, nil }}
	d := &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) { return false, nil }}
	l, _ := testLoop(t, ld, d)
	// The leader connection died during Expire: IsHeld now reports false.
	d.expireErr = errors.New("conn closed")
	l.leader = &lostLeader{fakeLeader: ld, lostAfter: &d.expired}
	l.cycle(ctx, ctx)
	if ld.releases != 1 {
		t.Fatalf("releases %d, want 1", ld.releases)
	}
}

// lostLeader reports the lock lost once *lostAfter calls have happened.
type lostLeader struct {
	*fakeLeader
	lostAfter *int
}

func (l *lostLeader) IsHeld(ctx context.Context) bool {
	return *l.lostAfter == 0 && l.fakeLeader.IsHeld(ctx)
}

func TestCycleDispatchErrorReleasesAndLogsError(t *testing.T) {
	ctx := context.Background()
	logs := captureLogs(t)
	ld := &fakeLeader{acquire: func() (int64, bool, error) { return 1, true, nil }}
	d := &fakeDispatcher{active: func() bool { return true },
		dispatch: func() (bool, error) { return true, errors.New("dispatch db failure") }}
	l, reader := testLoop(t, ld, d)
	l.cycle(ctx, ctx)
	if ld.releases != 1 {
		t.Fatalf("releases %d", ld.releases)
	}
	rec := findLog(logs(), "Dispatch cycle failed")
	if rec == nil || rec["stage"] != "dispatch" || rec["error"] != "dispatch db failure" {
		t.Fatalf("log %v", rec)
	}
	if n := counter(t, reader, "jammy_dispatcher_cycle_errors", map[string]string{"stage": "dispatch"}); n != 1 {
		t.Fatalf("cycle_errors{stage=dispatch} %d", n)
	}
}

func TestCycleAcquireErrorLogsMessage(t *testing.T) {
	ctx := context.Background()
	logs := captureLogs(t)
	ld := &fakeLeader{acquire: func() (int64, bool, error) { return 0, false, errors.New("pool exhausted") }}
	l, _ := testLoop(t, ld, &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) { return false, nil }})
	l.cycle(ctx, ctx)
	rec := findLog(logs(), "Dispatch cycle failed")
	if rec == nil || rec["stage"] != "acquire" || rec["error"] != "pool exhausted" {
		t.Fatalf("log %v", rec)
	}
}

func TestLeaderTransitionsLoggedAndCounted(t *testing.T) {
	ctx := context.Background()
	logs := captureLogs(t)
	gen := int64(7)
	ok := true
	ld := &fakeLeader{acquire: func() (int64, bool, error) { return gen, ok, nil }}
	d := &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) { return false, nil }}
	l, reader := testLoop(t, ld, d)
	l.cycle(ctx, ctx) // acquired generation 7
	l.cycle(ctx, ctx) // steady: no transition
	ok = false
	l.cycle(ctx, ctx) // lost
	acquired := findLog(logs(), "Leader acquired")
	if acquired == nil || acquired["level"] != "INFO" || acquired["generation"] != float64(7) {
		t.Fatalf("acquired log %v", acquired)
	}
	lost := findLog(logs(), "Leader lost")
	if lost == nil || lost["level"] != "INFO" || lost["generation"] != float64(7) {
		t.Fatalf("lost log %v", lost)
	}
	if n := counter(t, reader, "jammy_dispatcher_leader_transitions", map[string]string{"kind": "acquired"}); n != 1 {
		t.Fatalf("acquired %d", n)
	}
	if n := counter(t, reader, "jammy_dispatcher_leader_transitions", map[string]string{"kind": "lost"}); n != 1 {
		t.Fatalf("lost %d", n)
	}
}

func TestComplianceVerdictsCounted(t *testing.T) {
	ctx := context.Background()
	ld := &fakeLeader{acquire: func() (int64, bool, error) { return 1, true, nil }}
	d := &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) { return false, nil }}
	l, reader := testLoop(t, ld, d)
	// Series exist at 0 before the first verdict.
	for _, result := range []string{"met", "not_met", "no_data"} {
		if n := counter(t, reader, "jammy_dispatcher_compliance", map[string]string{"result": result}); n != 0 {
			t.Fatalf("%s %d", result, n)
		}
		if !hasPoint(t, reader, "jammy_dispatcher_compliance", "result", result) {
			t.Fatalf("compliance{result=%s} not pre-initialised", result)
		}
	}
	l.compliance = func(context.Context, leader.DB) (compliance.Verdicts, error) {
		return compliance.Verdicts{Met: 2, NotMet: 1, NoData: 3}, nil
	}
	l.cycle(ctx, ctx)
	for result, want := range map[string]int64{"met": 2, "not_met": 1, "no_data": 3} {
		if n := counter(t, reader, "jammy_dispatcher_compliance", map[string]string{"result": result}); n != want {
			t.Fatalf("compliance{result=%s} %d, want %d", result, n, want)
		}
	}
}

func hasPoint(t *testing.T, reader *sdkmetric.ManualReader, name, key, value string) bool {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if m.Name != name || !ok {
				continue
			}
			for _, point := range sum.DataPoints {
				if got, found := point.Attributes.Value(attribute.Key(key)); found && got.AsString() == value {
					return true
				}
			}
		}
	}
	return false
}

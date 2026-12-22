package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/compliance"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/dispatch"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease/leasetest"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/sqsdrain"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/testdb"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

var smokePattern = regexp.MustCompile(`^([A-Z0-9_]+\ is\ required|invalid\ [A-Z0-9_]+(:.*)?)$`)

var envNames = []string{
	"SITE_ID", "INSTANCE_ID", "LOG_LEVEL", "PIPELINE_MODE", "HTTP_PORT", "ADMIN_PORT", "SHUTDOWN_TIMEOUT_SECONDS",
	"DATABASE_URL", "DB_POOL_MIN", "DB_POOL_MAX", "PLANT_GATEWAY_URL", "COMMAND_TIMEOUT_SECONDS",
	"DISPATCH_POLL_SECONDS", "COMPLIANCE_GRACE_SECONDS", "COMPLIANCE_TOLERANCE", "ALLOCATION_STATE_MAX_AGE",
	"LEASE_MODE", "LEASE_TABLE", "LEASE_AUTO_ACQUIRE", "LEASE_KEY_NAME", "LEASE_KEY_VALUE", "LEASE_HOLDER",
	"LEASE_TTL_SECONDS", "LEASE_RENEW_SECONDS", "LEASE_FENCE_SECONDS", "DYNAMODB_ENDPOINT", "SQS_QUEUE_URL",
	"SQS_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT", "ALLOCATION_MODE", "RANKING_ABNORMAL_LOOKBACK",
	"CONTROL_EVENTS_ENABLED", "CONTROL_EVENTS_STREAM", "CONTROL_EVENTS_MAX_AGE", "CONTROL_EVENTS_MAX_BYTES",
	"NATS_URL", "LEASE_LIVENESS_SECONDS", "DISPATCH_CYCLE_TIMEOUT_SECONDS",
	"DISPATCH_DB_STATEMENT_TIMEOUT_SECONDS", "DISPATCH_DB_LOCK_TIMEOUT_SECONDS",
	"HMAC_KEYS_FILE", "HMAC_MAX_SKEW_SECONDS", "HMAC_KEY_ID_HEADER", "HMAC_TIMESTAMP_HEADER", "HMAC_SIGNATURE_HEADER",
}

// clearEnv unsets every dispatcher setting for the test.
func clearEnv(t *testing.T) {
	t.Helper()
	for _, name := range envNames {
		for _, n := range []string{name, name + "_FILE"} {
			t.Setenv(n, "")
			_ = os.Unsetenv(n)
		}
	}
}

func validEnv(t *testing.T) {
	t.Helper()
	clearEnv(t)
	t.Setenv("SITE_ID", "site-a")
	t.Setenv("INSTANCE_ID", "dispatcher-a1")
	t.Setenv("PLANT_GATEWAY_URL", "http://127.0.0.1:1")
	t.Setenv("LEASE_MODE", "disabled")
}

func TestSmokeError(t *testing.T) {
	clearEnv(t)
	t.Setenv("SITE_ID", "ci")
	_, err := load()
	if err == nil || err.Error() != "PLANT_GATEWAY_URL is required" || !smokePattern.MatchString(err.Error()) {
		t.Fatalf("got %v", err)
	}
	t.Setenv("PLANT_GATEWAY_URL", "http://plantsim:8080")
	if _, err := load(); err == nil || err.Error() != "LEASE_MODE is required" {
		t.Fatalf("got %v", err)
	}
}

func TestLoadDefaults(t *testing.T) {
	validEnv(t)
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.commandTimeout != 10*time.Second || cfg.poll != time.Second || cfg.graceSeconds != 120 ||
		cfg.maxAge != 900*time.Second || cfg.tolerance != "0.05" || cfg.lease.Mode != "disabled" || cfg.sqsURL != "" ||
		cfg.allocationMode != "proportional" || cfg.abnormalLookback != 15*time.Minute || cfg.controlEvents != nil ||
		cfg.liveness != 0 {
		t.Fatalf("defaults %+v", cfg)
	}
}

func TestAllocationModeInvalidRejected(t *testing.T) {
	validEnv(t)
	t.Setenv("ALLOCATION_MODE", "random")
	if _, err := load(); err == nil || err.Error() != "ALLOCATION_MODE must be proportional or ranking" {
		t.Fatalf("got %v", err)
	}
	t.Setenv("ALLOCATION_MODE", "ranking")
	t.Setenv("RANKING_ABNORMAL_LOOKBACK", "5m")
	if cfg, err := load(); err != nil || cfg.allocationMode != "ranking" || cfg.abnormalLookback != 5*time.Minute {
		t.Fatalf("%+v %v", cfg, err)
	}
}

func dynamoEnv(t *testing.T) {
	validEnv(t)
	t.Setenv("LEASE_MODE", "dynamodb")
	t.Setenv("LEASE_TABLE", "test")
	t.Setenv("LEASE_AUTO_ACQUIRE", "false")
}

func TestLivenessMinimumRejected(t *testing.T) {
	dynamoEnv(t)
	cfg, err := load()
	if err != nil || cfg.liveness != 20*time.Second {
		t.Fatalf("%+v %v", cfg, err)
	}
	t.Setenv("LEASE_LIVENESS_SECONDS", "14")
	if _, err := load(); err == nil || err.Error() != "LEASE_LIVENESS_SECONDS must be at least 15" {
		t.Fatalf("got %v", err)
	}
	// A shorter lease TTL lowers the floor to the TTL.
	t.Setenv("LEASE_TTL_SECONDS", "2")
	t.Setenv("LEASE_RENEW_SECONDS", "1")
	t.Setenv("LEASE_FENCE_SECONDS", "1")
	t.Setenv("LEASE_LIVENESS_SECONDS", "1")
	if _, err := load(); err == nil || err.Error() != "LEASE_LIVENESS_SECONDS must be at least 2" {
		t.Fatalf("got %v", err)
	}
	t.Setenv("LEASE_LIVENESS_SECONDS", "2")
	if cfg, err := load(); err != nil || cfg.liveness != 2*time.Second {
		t.Fatalf("%+v %v", cfg, err)
	}
	for _, value := range []string{"0", "-1", "x"} {
		t.Setenv("LEASE_LIVENESS_SECONDS", value)
		if _, err := load(); err == nil || !strings.Contains(err.Error(), "LEASE_LIVENESS_SECONDS") {
			t.Fatalf("%q: got %v", value, err)
		}
	}
	// Without a DynamoDB lease the setting is ignored.
	validEnv(t)
	t.Setenv("LEASE_LIVENESS_SECONDS", "1")
	if cfg, err := load(); err != nil || cfg.liveness != 0 {
		t.Fatalf("%+v %v", cfg, err)
	}
}

func TestLivezDetectsStalledLeaseLoop(t *testing.T) {
	now := time.Unix(100, 0)
	a := newAttempts(func() time.Time { return now })
	live := a.live(2 * time.Second)
	if !live() {
		t.Fatal("not live after start")
	}
	now = now.Add(2 * time.Second)
	if !live() {
		t.Fatal("not live at the limit")
	}
	now = now.Add(time.Millisecond)
	if live() {
		t.Fatal("live after the limit")
	}
	a.mark()
	if !live() {
		t.Fatal("not live after a new attempt")
	}
	now = now.Add(time.Hour)
	if !a.live(0)() {
		t.Fatal("liveness without a lease must always pass")
	}
}

func TestLivezServesLiveness(t *testing.T) {
	live := atomic.Bool{}
	port := freePort(t)
	server, err := serveAdmin(port, admin.New(0, nil), live.Load)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	get := func(path string) int {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d%s", port, path))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if code := get("/livez"); code != http.StatusServiceUnavailable {
		t.Fatalf("livez %d", code)
	}
	live.Store(true)
	if code := get("/livez"); code != http.StatusOK {
		t.Fatalf("livez %d", code)
	}
	if code := get("/readyz"); code != http.StatusOK {
		t.Fatalf("readyz %d", code)
	}
}

func TestRenewLoopMarksEveryAttempt(t *testing.T) {
	now := time.Unix(100, 0)
	var mu sync.Mutex
	a := newAttempts(func() time.Time { mu.Lock(); defer mu.Unlock(); return now })
	mu.Lock()
	now = now.Add(time.Minute)
	mu.Unlock()
	// A standby dispatcher (not leader) still counts its attempts.
	d, err := dispatch.New(dispatch.Options{Leader: leader.New(nil, "dispatcher", "a")})
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	close(stop)
	renewLoop(context.Background(), stop, nil, d, time.Hour, a)
	if !a.live(time.Second)() {
		t.Fatal("renew loop did not mark its attempt")
	}
}

func controlEventsEnv(t *testing.T) {
	validEnv(t)
	t.Setenv("DB_POOL_MAX", "2")
	t.Setenv("CONTROL_EVENTS_ENABLED", "true")
	t.Setenv("CONTROL_EVENTS_STREAM", "control-a")
	t.Setenv("NATS_URL", "nats://127.0.0.1:1")
}

func TestControlEventSettings(t *testing.T) {
	controlEventsEnv(t)
	cfg, err := load()
	if err != nil || cfg.controlEvents == nil || *cfg.controlEvents != (relaySettings{"control-a", 168 * time.Hour, 1 << 30, 1}) {
		t.Fatalf("%+v %v", cfg.controlEvents, err)
	}
	for _, tc := range []struct{ name, value, message string }{
		{"CONTROL_EVENTS_STREAM", "", "CONTROL_EVENTS_STREAM is required"},
		{"CONTROL_EVENTS_STREAM", "control.a", "invalid CONTROL_EVENTS_STREAM"},
		{"CONTROL_EVENTS_STREAM", "control a", "invalid CONTROL_EVENTS_STREAM"},
		{"NATS_URL", "", "NATS_URL is required"},
		{"NATS_URL", "http://nats", "invalid NATS_URL"},
		{"DB_POOL_MAX", "1", "DB_POOL_MAX must be at least 2"},
		{"CONTROL_EVENTS_MAX_AGE", "0s", "CONTROL_EVENTS_MAX_AGE must be positive"},
		{"CONTROL_EVENTS_MAX_BYTES", "0", "invalid CONTROL_EVENTS_MAX_BYTES"},
		{"CONTROL_EVENTS_REPLICAS", "0", "invalid CONTROL_EVENTS_REPLICAS"},
		{"CONTROL_EVENTS_REPLICAS", "6", "invalid CONTROL_EVENTS_REPLICAS"},
		{"CONTROL_EVENTS_REPLICAS", "abc", "invalid CONTROL_EVENTS_REPLICAS"},
		{"CONTROL_EVENTS_ENABLED", "yes", "CONTROL_EVENTS_ENABLED must be true or false"},
	} {
		controlEventsEnv(t)
		t.Setenv(tc.name, tc.value)
		if _, err := load(); err == nil || err.Error() != tc.message {
			t.Fatalf("%s=%q: got %v", tc.name, tc.value, err)
		}
	}
	controlEventsEnv(t)
	t.Setenv("CONTROL_EVENTS_REPLICAS", "3")
	if cfg, err := load(); err != nil || cfg.controlEvents == nil || cfg.controlEvents.replicas != 3 {
		t.Fatalf("replicas=3: %+v %v", cfg.controlEvents, err)
	}
	// Disabled control events need no NATS settings.
	validEnv(t)
	t.Setenv("CONTROL_EVENTS_ENABLED", "false")
	t.Setenv("DB_POOL_MAX", "1")
	if cfg, err := load(); err != nil || cfg.controlEvents != nil {
		t.Fatalf("%+v %v", cfg, err)
	}
}

func TestRejectsInvalidEnv(t *testing.T) {
	for _, tc := range []struct{ name, value string }{
		{"INSTANCE_ID", ""},
		{"COMMAND_TIMEOUT_SECONDS", "0"},
		{"DISPATCH_POLL_SECONDS", "0"},
		{"COMPLIANCE_TOLERANCE", "0"},
		{"COMMAND_TIMEOUT_SECONDS", "1s"},
		{"COMPLIANCE_GRACE_SECONDS", "-1"},
		{"COMPLIANCE_TOLERANCE", "NaN"},
		{"ALLOCATION_STATE_MAX_AGE", "120"},
		{"PLANT_GATEWAY_URL", "plantsim:8080"},
		{"SQS_ENDPOINT", "localhost"},
		{"LEASE_MODE", "static"},
		{"ALLOCATION_MODE", "other"},
		{"RANKING_ABNORMAL_LOOKBACK", "15"},
	} {
		validEnv(t)
		t.Setenv(tc.name, tc.value)
		if _, err := load(); err == nil || !strings.Contains(err.Error(), tc.name) {
			t.Fatalf("%s=%q: got %v", tc.name, tc.value, err)
		}
	}
}

// --- SQS drain loop ---

type drainFakeLeader struct{ gen atomic.Int64 }

func (l *drainFakeLeader) Generation() int64 { return l.gen.Load() }
func (l *drainFakeLeader) Tx(context.Context, func(leader.DB) error) error {
	return errors.New("unused")
}

type activeFunc func() bool

func (f activeFunc) ActiveLease(context.Context) lease.State { return lease.State{Active: f()} }

type blockingDrain struct{ calls atomic.Int32 }

func (d *blockingDrain) DrainOnce(ctx context.Context, _ sqsdrain.Leader, _ func(context.Context) lease.State) bool {
	d.calls.Add(1)
	<-ctx.Done() // a long poll that only shutdown ends
	return true
}

func TestDrainStopsPromptlyOnShutdown(t *testing.T) {
	ld := &drainFakeLeader{}
	ld.gen.Store(1)
	drain := &blockingDrain{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		drainLoop(ctx, ld, activeFunc(func() bool { return true }), drain, time.Hour)
		close(done)
	}()
	for drain.calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	began := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("drain loop did not stop on shutdown")
	}
	if time.Since(began) > time.Second {
		t.Fatal("slow stop")
	}
}

type countingDrain struct {
	calls  atomic.Int32
	result bool
}

func (d *countingDrain) DrainOnce(context.Context, sqsdrain.Leader, func(context.Context) lease.State) bool {
	d.calls.Add(1)
	return d.result
}

func TestDrainLoopWaitsWhileNotLeaseHolder(t *testing.T) {
	for _, tc := range []struct {
		gen    int64
		active bool
	}{{0, true}, {1, false}} {
		ld := &drainFakeLeader{}
		ld.gen.Store(tc.gen)
		drain := &countingDrain{}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		drainLoop(ctx, ld, activeFunc(func() bool { return tc.active }), drain, time.Hour)
		cancel()
		if drain.calls.Load() != 0 {
			t.Fatalf("%+v: drained %d times", tc, drain.calls.Load())
		}
	}
}

func TestDrainLoopBacksOffOneSecondAfterErrors(t *testing.T) {
	ld := &drainFakeLeader{}
	ld.gen.Store(1)
	drain := &countingDrain{result: false}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	drainLoop(ctx, ld, activeFunc(func() bool { return true }), drain, time.Hour)
	if calls := drain.calls.Load(); calls != 2 {
		t.Fatalf("drained %d times in 1.5 s", calls)
	}
}

// --- cycle with fakes ---

type fakeLeader struct {
	mu       sync.Mutex
	gen      int64
	acquire  func() (int64, bool, error)
	releases int
}

func (l *fakeLeader) Generation() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.gen
}

func (l *fakeLeader) TryAcquire(context.Context) (int64, bool, error) {
	gen, ok, err := l.acquire()
	l.mu.Lock()
	defer l.mu.Unlock()
	if ok {
		l.gen = gen
	} else {
		l.gen = 0
	}
	return gen, ok, err
}

func (l *fakeLeader) Release(context.Context, int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.gen = 0
	l.releases++
}

func (l *fakeLeader) IsHeld(context.Context) bool { return l.Generation() != 0 }

func (l *fakeLeader) Tx(_ context.Context, fn func(leader.DB) error) error { return fn(nil) }

type fakeDispatcher struct {
	active       func() bool
	dispatch     func() (bool, error)
	expired      int
	refreshed    int
	expireErr    error
	refreshErr   error
	pendingCount int64
	pendingAge   float64
}

func (d *fakeDispatcher) ActiveLease(context.Context) lease.State {
	return lease.State{Active: d.active()}
}
func (d *fakeDispatcher) DispatchNext(context.Context, context.Context, context.Context, []string) (string, error) {
	ok, err := d.dispatch()
	if !ok {
		return "", err
	}
	return "instruction", err
}
func (d *fakeDispatcher) DispatchBatch(context.Context, context.Context, context.Context, int) error {
	_, err := d.dispatch()
	return err
}
func (d *fakeDispatcher) PendingStats(context.Context) (int64, float64, error) {
	return d.pendingCount, d.pendingAge, nil
}
func (d *fakeDispatcher) Expire(context.Context) error { d.expired++; return d.expireErr }
func (d *fakeDispatcher) RefreshRanking(context.Context) error {
	d.refreshed++
	return d.refreshErr
}

func testLoop(t *testing.T, ld cycleLeader, d cycleDispatcher) (*loop, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	l, err := newLoop(ld, d, settings{cycleTimeout: time.Minute, poll: 60 * time.Second, tolerance: "0.05"}, meter)
	if err != nil {
		t.Fatal(err)
	}
	l.compliance = func(context.Context, leader.DB) (compliance.Verdicts, error) { return compliance.Verdicts{}, nil }
	return l, reader
}

func gauges(t *testing.T, reader *sdkmetric.ManualReader) [2]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	values := map[string]int64{}
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if g, ok := m.Data.(metricdata.Gauge[int64]); ok && len(g.DataPoints) > 0 {
				values[m.Name] = g.DataPoints[0].Value
			}
		}
	}
	return [2]int64{values["jammy_dispatcher_is_leader"], values["jammy_dispatcher_lease_active"]}
}

func TestCycleRetriesAfterOneSecond(t *testing.T) {
	ctx := context.Background()
	unavailable := &fakeLeader{acquire: func() (int64, bool, error) { return 0, false, errors.New("database unavailable") }}
	l, _ := testLoop(t, unavailable, &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) { return false, nil }})
	for range 3 {
		if delay := l.cycle(ctx, ctx); delay != time.Second {
			t.Fatalf("delay %v", delay)
		}
	}
	if unavailable.releases != 3 {
		t.Fatalf("releases %d", unavailable.releases)
	}

	healthy := &fakeLeader{acquire: func() (int64, bool, error) { return 1, true, nil }}
	d := &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) { return false, nil }}
	l, _ = testLoop(t, healthy, d)
	if delay := l.cycle(ctx, ctx); delay != 60*time.Second {
		t.Fatalf("poll delay %v", delay)
	}
	if d.expired != 1 || d.refreshed != 1 || healthy.releases != 0 {
		t.Fatalf("expired %d refreshed %d releases %d", d.expired, d.refreshed, healthy.releases)
	}
}

func TestGaugesDoNotFlicker(t *testing.T) {
	ctx := context.Background()
	cycle := 0
	observed := map[string][2]int64{}
	var reader *sdkmetric.ManualReader
	ld := &fakeLeader{acquire: func() (int64, bool, error) {
		if cycle == 1 {
			observed["during_try_acquire"] = gauges(t, reader)
		}
		if cycle >= 2 {
			return 0, false, nil
		}
		return 1, true, nil
	}}
	d := &fakeDispatcher{
		active: func() bool {
			if cycle == 1 {
				observed["during_active_lease"] = gauges(t, reader)
			}
			return true
		},
		dispatch: func() (bool, error) { return false, nil },
	}
	l, r := testLoop(t, ld, d)
	reader = r
	for cycle = 0; cycle < 3; cycle++ {
		l.cycle(ctx, ctx)
		observed[fmt.Sprintf("after_cycle_%d", cycle)] = gauges(t, reader)
	}
	want := map[string][2]int64{
		"after_cycle_0": {1, 1}, "during_try_acquire": {1, 1}, "during_active_lease": {1, 1},
		"after_cycle_1": {1, 1}, "after_cycle_2": {0, 0},
	}
	if fmt.Sprint(observed) != fmt.Sprint(want) {
		t.Fatalf("observed %v", observed)
	}
}

func TestCycleStopsDispatchingWhenStopped(t *testing.T) {
	ld := &fakeLeader{acquire: func() (int64, bool, error) { return 1, true, nil }}
	calls := 0
	d := &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) { calls++; return true, nil }}
	l, _ := testLoop(t, ld, d)
	l.cycle(context.Background(), context.Background())
	if calls != maxInstructionsPerCycle || d.expired != 1 {
		t.Fatalf("calls %d expired %d", calls, d.expired)
	}
	stopped, cancel := context.WithCancel(context.Background())
	cancel()
	calls = 0
	l.cycle(context.Background(), stopped)
	if calls != 0 {
		t.Fatalf("dispatched %d after stop", calls)
	}
}

// --- PostgreSQL integration ---

func seed(t *testing.T, pool *pgxpool.Pool, assets int) {
	t.Helper()
	ctx := context.Background()
	for i := 1; i <= assets; i++ {
		asset := fmt.Sprintf("solar-%d", i)
		if _, err := pool.Exec(ctx, "INSERT INTO jammy.assets VALUES ($1,'tenant-a','solar',100)", asset); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "INSERT INTO jammy.latest_state VALUES ($1,'solar',40,now(),now())", asset); err != nil {
			t.Fatal(err)
		}
	}
}

func insertInstruction(t *testing.T, pool *pgxpool.Pool, target string) string {
	t.Helper()
	id := uuid.NewString()
	if _, err := pool.Exec(context.Background(), `INSERT INTO jammy.instructions
		(instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source)
		VALUES ($1, '{}', $2, $3::numeric, now() - interval '5 minutes', now() + interval '10 minutes', 'accepted', 'https')`,
		id, fmt.Sprintf("%064d", 0), target); err != nil {
		t.Fatal(err)
	}
	return id
}

func status(t *testing.T, pool *pgxpool.Pool, id string) string {
	t.Helper()
	var s string
	if err := pool.QueryRow(context.Background(), "SELECT status FROM jammy.instructions WHERE instruction_id=$1", id).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

func acked(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM jammy.commands WHERE status='acked'").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func ackGateway(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(server.Close)
	return server
}

func realLoop(t *testing.T, pool *pgxpool.Pool, gatewayURL string, meter *sdkmetric.MeterProvider) (*loop, *leader.Leader) {
	t.Helper()
	ld := leader.New(pool, "dispatcher", "dispatcher-test")
	t.Cleanup(func() { ld.Release(context.Background(), 0) })
	m := meter.Meter("dispatcher")
	d, err := dispatch.New(dispatch.Options{GatewayURL: gatewayURL, Leader: ld, CommandTimeout: 300 * time.Millisecond,
		MaxAge: 120 * time.Second, SiteID: "site-a", Meter: m})
	if err != nil {
		t.Fatal(err)
	}
	l, err := newLoop(ld, d, settings{cycleTimeout: time.Minute, poll: time.Second, graceSeconds: 120, tolerance: "0.05"}, m)
	if err != nil {
		t.Fatal(err)
	}
	return l, ld
}

func TestCycleDispatchesMultipleInstructions(t *testing.T) {
	_, pool := testdb.New(t)
	seed(t, pool, 1)
	var ids []string
	for range 5 {
		ids = append(ids, insertInstruction(t, pool, "10.000"))
	}
	l, ld := realLoop(t, pool, ackGateway(t).URL, sdkmetric.NewMeterProvider())
	ctx := context.Background()
	if delay := l.cycle(ctx, ctx); delay != time.Second {
		t.Fatalf("delay %v", delay)
	}
	for _, id := range ids {
		if s := status(t, pool, id); s != "dispatched" {
			t.Fatalf("%s: %s", id, s)
		}
	}
	if ld.Generation() == 0 || acked(t, pool) != 5 {
		t.Fatalf("generation %d acked %d", ld.Generation(), acked(t, pool))
	}
}

type fakeQueue struct {
	mu      sync.Mutex
	batches [][]types.Message
	stall   chan struct{} // GetQueueAttributes waits on it when set
}

func (q *fakeQueue) ReceiveMessage(context.Context, *sqs.ReceiveMessageInput, ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.batches) == 0 {
		return nil, errors.New("endpoint unavailable")
	}
	batch := q.batches[0]
	q.batches = q.batches[1:]
	return &sqs.ReceiveMessageOutput{Messages: batch}, nil
}

func (q *fakeQueue) DeleteMessage(context.Context, *sqs.DeleteMessageInput, ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	return &sqs.DeleteMessageOutput{}, nil
}

func (q *fakeQueue) ChangeMessageVisibilityBatch(context.Context, *sqs.ChangeMessageVisibilityBatchInput, ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	return &sqs.ChangeMessageVisibilityBatchOutput{}, nil
}

func (q *fakeQueue) GetQueueAttributes(ctx context.Context, _ *sqs.GetQueueAttributesInput, _ ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	if q.stall != nil {
		select {
		case <-q.stall:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &sqs.GetQueueAttributesOutput{}, nil
}

func TestMetricsNamesLabelsBuckets(t *testing.T) {
	_, pool := testdb.New(t)
	seed(t, pool, 4)
	insertInstruction(t, pool, "160.000")
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			AssetID string `json:"asset_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch body.AssetID {
		case "solar-1":
			w.WriteHeader(http.StatusOK)
		case "solar-2":
			w.WriteHeader(http.StatusConflict)
		case "solar-3":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			time.Sleep(time.Second)
		}
	}))
	t.Cleanup(gateway.Close)

	meter, shutdown, err := obs.Setup(service, config.Common{SiteID: "test", InstanceID: "dispatcher-test", LogLevel: "info"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })
	payload := `{"instruction_id":"inst-sqs-1","target_reduction_kw":"10.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`
	conflicting := strings.Replace(payload, `"10.000"`, `"1.000"`, 1)
	queue := &fakeQueue{batches: [][]types.Message{{
		signedMessage(payload, "r1"), signedMessage(payload, "r2"), signedMessage(conflicting, "r3"), signedMessage("{}", "r4"),
	}}}
	drain, err := sqsdrain.New(queue, "http://127.0.0.1:1/queue", meter, sqsdrain.Options{Auth: testAuth})
	if err != nil {
		t.Fatal(err)
	}
	ld := leader.New(pool, "dispatcher", "dispatcher-test")
	t.Cleanup(func() { ld.Release(context.Background(), 0) })
	d, err := dispatch.New(dispatch.Options{GatewayURL: gateway.URL, Leader: ld, CommandTimeout: 300 * time.Millisecond,
		MaxAge: 120 * time.Second, Meter: meter})
	if err != nil {
		t.Fatal(err)
	}
	l, err := newLoop(ld, d, settings{cycleTimeout: time.Minute, poll: time.Second, graceSeconds: 120, tolerance: "0.05"}, meter)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	l.cycle(ctx, ctx)
	// The first drain handles the batch; the second receive fails.
	for range 2 {
		drain.DrainOnce(ctx, ld, d.ActiveLease)
	}

	recorder := httptest.NewRecorder()
	obs.MetricsHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	text := recorder.Body.String()
	const labels = `instance="dispatcher-test",service="dispatcher",site="test"`
	for _, line := range []string{
		`jammy_dispatcher_is_leader{` + labels + `} 1`,
		`jammy_dispatcher_lease_active{` + labels + `} 1`,
	} {
		if !strings.Contains(text, line+"\n") {
			t.Fatalf("missing %q in\n%s", line, text)
		}
	}
	for metricName, results := range map[string][]string{
		"jammy_dispatcher_commands_total": {"acked", "error", "stale_epoch", "timeout"},
		"jammy_dispatcher_sqs_total":      {"conflict", "duplicate", "error", "inserted", "invalid"},
	} {
		var got []string
		for _, m := range regexp.MustCompile(metricName+`\{instance="dispatcher-test",(?:reason="[0-9a-z]+",)?result="([a-z_]+)",service="dispatcher",site="test"\} 1\n`).FindAllStringSubmatch(text, -1) {
			got = append(got, m[1])
		}
		slices.Sort(got)
		if !slices.Equal(got, results) {
			t.Fatalf("%s results %v, want %v\n%s", metricName, got, results, text)
		}
	}
	// Failed commands keep their result value and add the failure class as reason.
	for _, line := range []string{
		`jammy_dispatcher_commands_total{instance="dispatcher-test",reason="5xx",result="error",service="dispatcher",site="test"} 1`,
		`jammy_dispatcher_commands_total{instance="dispatcher-test",reason="4xx",result="stale_epoch",service="dispatcher",site="test"} 1`,
		`jammy_dispatcher_commands_total{instance="dispatcher-test",reason="transport",result="timeout",service="dispatcher",site="test"} 1`,
	} {
		if !strings.Contains(text, line+"\n") {
			t.Fatalf("missing %q in\n%s", line, text)
		}
	}
	var buckets []string
	for _, m := range regexp.MustCompile(`jammy_dispatcher_dispatch_duration_seconds_bucket\{instance="dispatcher-test",service="dispatcher",site="test",le="([^"]+)"\}`).FindAllStringSubmatch(text, -1) {
		buckets = append(buckets, m[1])
	}
	want := []string{"0.001", "0.0025", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf"}
	if !slices.Equal(buckets, want) {
		t.Fatalf("buckets %v\n%s", buckets, text)
	}
}

// --- readiness ---

func TestReadyzDoesNotWaitForLeaderTransaction(t *testing.T) {
	_, pool := testdb.New(t)
	ctx := context.Background()
	ld := leader.New(pool, "dispatcher", "a")
	if _, ok, err := ld.TryAcquire(ctx); err != nil || !ok {
		t.Fatalf("acquire %v %v", ok, err)
	}
	defer ld.Release(ctx, 0)
	inTx, release := make(chan struct{}), make(chan struct{})
	done := make(chan error)
	go func() {
		done <- ld.Tx(ctx, func(leader.DB) error {
			close(inTx)
			<-release
			return nil
		})
	}()
	<-inTx
	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
	ready := postgresReady(pool, ld)(probeCtx)
	cancel()
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !ready {
		t.Fatal("readiness waited for the leader transaction")
	}
}

func TestReadyzSingleConnection(t *testing.T) {
	dsn, _ := testdb.New(t)
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns, cfg.MinConns = 1, 0
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx := context.Background()
	ld := leader.New(pool, "dispatcher", "dispatcher-single-pool")
	check := postgresReady(pool, ld)
	probe := func() bool {
		c, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		return check(c)
	}
	if !probe() {
		t.Fatal("not ready before leading")
	}
	if _, ok, err := ld.TryAcquire(ctx); err != nil || !ok {
		t.Fatalf("acquire %v %v", ok, err)
	}
	defer ld.Release(ctx, 0)
	if !probe() {
		t.Fatal("not ready while the leader holds the only connection")
	}
}

func TestReadyzBoundsStalledAWSChecks(t *testing.T) {
	for _, stalled := range [][]string{{"lease"}, {"sqs"}, {"lease", "sqs"}} {
		release := make(chan struct{})
		table := &leasetest.Table{}
		if slices.Contains(stalled, "lease") {
			table.OnGet = func(*dynamodb.GetItemInput) { <-release }
		}
		queue := &fakeQueue{}
		if slices.Contains(stalled, "sqs") {
			queue.stall = release
		}
		drain, err := sqsdrain.New(queue, "http://127.0.0.1:1/queue", sdkmetric.NewMeterProvider().Meter("test"), sqsdrain.Options{Auth: testAuth})
		if err != nil {
			t.Fatal(err)
		}
		l := lease.New(table, lease.Options{Holder: "site-a", KeyName: "lease_id", KeyValue: "db-primary",
			TTL: 15 * time.Second, Renew: 5 * time.Second, Fence: 10 * time.Second})
		probe := admin.New(0, map[string]func(context.Context) bool{"lease": l.Ready, "sqs": drain.Ready})
		started := time.Now()
		recorder := httptest.NewRecorder()
		probe.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		elapsed := time.Since(started)
		close(release)
		if recorder.Code != http.StatusServiceUnavailable || elapsed > 2*time.Second {
			t.Fatalf("%v: code %d after %v", stalled, recorder.Code, elapsed)
		}
	}
}

// --- shutdown ---

func freePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().(*net.TCPAddr).Port
}

func TestShutdownFinishesInflightSend(t *testing.T) {
	dsn, pool := testdb.New(t)
	seed(t, pool, 1)
	arrived, release := make(chan struct{}, 1), make(chan struct{})
	var calls atomic.Int32
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		arrived <- struct{}{}
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(gateway.Close)
	validEnv(t)
	port := freePort(t)
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("PLANT_GATEWAY_URL", gateway.URL)
	t.Setenv("ADMIN_PORT", strconv.Itoa(port))
	t.Setenv("DB_POOL_MAX", "2")
	t.Setenv("SHUTDOWN_TIMEOUT_SECONDS", "5")
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	id := insertInstruction(t, pool, "25.000")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- cfg.run(ctx) }()
	select {
	case <-arrived:
	case err := <-finished:
		t.Fatalf("run stopped early: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("no command was sent")
	}
	readyz := func() int {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/readyz", port))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		return resp.StatusCode
	}
	if code := readyz(); code != http.StatusOK {
		t.Fatalf("readyz before shutdown %d", code)
	}
	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for readyz() != http.StatusServiceUnavailable {
		if time.Now().After(deadline) {
			t.Fatal("readyz did not drain")
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not stop")
	}
	var commandStatus string
	var locks int
	if err := pool.QueryRow(context.Background(), "SELECT status FROM jammy.commands WHERE instruction_id=$1", id).Scan(&commandStatus); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'
		AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&locks); err != nil {
		t.Fatal(err)
	}
	if commandStatus != "acked" || locks != 0 || calls.Load() != 1 {
		t.Fatalf("command %s advisory locks %d calls %d", commandStatus, locks, calls.Load())
	}
}

func TestRunWithControlEventsAndUnreachableNATS(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			dsn, pool := testdb.New(t)
			seed(t, pool, 1)
			validEnv(t)
			port := freePort(t)
			t.Setenv("DATABASE_URL", dsn)
			t.Setenv("PLANT_GATEWAY_URL", ackGateway(t).URL)
			t.Setenv("ADMIN_PORT", strconv.Itoa(port))
			t.Setenv("DB_POOL_MAX", "2")
			t.Setenv("SHUTDOWN_TIMEOUT_SECONDS", "5")
			if enabled {
				// An unreachable NATS server must not affect dispatch or readiness.
				t.Setenv("CONTROL_EVENTS_ENABLED", "true")
				t.Setenv("CONTROL_EVENTS_STREAM", "control-a")
				t.Setenv("NATS_URL", "nats://127.0.0.1:1")
			}
			cfg, err := load()
			if err != nil {
				t.Fatal(err)
			}
			id := insertInstruction(t, pool, "25.000")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			finished := make(chan error, 1)
			go func() { finished <- cfg.run(ctx) }()
			deadline := time.Now().Add(15 * time.Second)
			for {
				var status string
				if err := pool.QueryRow(ctx, "SELECT status FROM jammy.instructions WHERE instruction_id=$1", id).Scan(&status); err != nil {
					t.Fatal(err)
				}
				if status == "dispatched" {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("status %s", status)
				}
				time.Sleep(50 * time.Millisecond)
			}
			resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/readyz", port))
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("readyz %d", resp.StatusCode)
			}
			cancel()
			select {
			case err := <-finished:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("run did not stop")
			}
			var results int
			if err := pool.QueryRow(context.Background(),
				"SELECT count(*) FROM jammy.control_events WHERE event_type = 'command.result'").Scan(&results); err != nil {
				t.Fatal(err)
			}
			if (results > 0) != enabled {
				t.Fatalf("command.result events %d", results)
			}
		})
	}
}

type deadlineLeader struct {
	fakeLeader
	deadlineSeen bool
}

func (l *deadlineLeader) TryAcquire(ctx context.Context) (int64, bool, error) {
	_, l.deadlineSeen = ctx.Deadline()
	if !l.deadlineSeen {
		return 0, false, errors.New("missing cycle deadline")
	}
	<-ctx.Done()
	return 0, false, ctx.Err()
}

func TestCycleBoundsDBWork(t *testing.T) {
	ld := &deadlineLeader{}
	l, _ := testLoop(t, ld, &fakeDispatcher{})
	l.cycleTimeout = 10 * time.Millisecond
	if delay := l.cycle(t.Context(), t.Context()); delay != errorBackoff || !ld.deadlineSeen || ld.releases != 1 {
		t.Fatalf("retry=%v deadline=%v releases=%d", delay, ld.deadlineSeen, ld.releases)
	}
}

func TestDispatcherPoolTimeouts(t *testing.T) {
	clearEnv(t)
	t.Setenv("SITE_ID", "test")
	t.Setenv("PLANT_GATEWAY_URL", "http://plant")
	t.Setenv("LEASE_MODE", "disabled")
	t.Setenv("DATABASE_URL", "postgres://localhost/test?application_name=dispatcher")
	t.Setenv("DISPATCH_CYCLE_TIMEOUT_SECONDS", "70")
	t.Setenv("DISPATCH_DB_STATEMENT_TIMEOUT_SECONDS", "8")
	t.Setenv("DISPATCH_DB_LOCK_TIMEOUT_SECONDS", "2")
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	pool, err := cfg.poolConfig()
	if err != nil {
		t.Fatal(err)
	}
	params := pool.ConnConfig.RuntimeParams
	if cfg.cycleTimeout != 70*time.Second || params["statement_timeout"] != "8000" ||
		params["lock_timeout"] != "2000" || params["application_name"] != "dispatcher" {
		t.Fatalf("cycle timeout=%v, runtime params=%v", cfg.cycleTimeout, params)
	}
}

// An exhausted cycle deadline ends the cycle; it is not a failure that drops leadership.
func TestCycleDeadlineKeepsLeadership(t *testing.T) {
	ld := &fakeLeader{acquire: func() (int64, bool, error) { return 1, true, nil }}
	d := &fakeDispatcher{active: func() bool { return true }, dispatch: func() (bool, error) {
		time.Sleep(20 * time.Millisecond)
		return true, nil
	}}
	l, _ := testLoop(t, ld, d)
	l.cycleTimeout = 10 * time.Millisecond
	if delay := l.cycle(t.Context(), t.Context()); delay != l.poll || ld.releases != 0 || d.expired != 1 {
		t.Fatalf("delay=%v releases=%d expired=%d", delay, ld.releases, d.expired)
	}
}

var testAuth = hmacauth.New(map[string][]byte{"router": []byte("test-secret")}, 300)

func signedMessage(body, receipt string) types.Message {
	ts := time.Now().Unix()
	attr := func(v string) types.MessageAttributeValue {
		return types.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(v)}
	}
	return types.Message{Body: aws.String(body), ReceiptHandle: aws.String(receipt),
		MessageAttributes: map[string]types.MessageAttributeValue{
			"X-Jammy-Key-Id":    attr("router"),
			"X-Jammy-Timestamp": attr(strconv.FormatInt(ts, 10)),
			"X-Jammy-Signature": attr(hmacauth.Sign([]byte("test-secret"), ts, "POST", "/v1/instructions", []byte(body))),
		}}
}

func TestSQSRequiresHMACKeys(t *testing.T) {
	validEnv(t)
	t.Setenv("SQS_QUEUE_URL", "https://sqs.example/jammy-commands.fifo")
	if _, err := load(); err == nil || err.Error() != "HMAC_KEYS_FILE is required" {
		t.Fatalf("got %v", err)
	}
	path := filepath.Join(t.TempDir(), "keys.json")
	if err := os.WriteFile(path, []byte(`{"router":"secret"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HMAC_KEYS_FILE", path)
	t.Setenv("HMAC_MAX_SKEW_SECONDS", "0")
	if _, err := load(); err == nil || err.Error() != "invalid HMAC_MAX_SKEW_SECONDS" {
		t.Fatalf("got %v", err)
	}
	t.Setenv("HMAC_MAX_SKEW_SECONDS", "300")
	t.Setenv("HMAC_SIGNATURE_HEADER", "X-Sig")
	cfg, err := load()
	if err != nil || cfg.sqsAuth == nil || cfg.sqsAuth.Headers().Signature != "X-Sig" {
		t.Fatalf("%+v %v", cfg, err)
	}
}

func TestPendingGaugesResetOnLeaseAndLeadershipLoss(t *testing.T) {
	for _, loseLeader := range []bool{false, true} {
		held, active := true, true
		ld := &fakeLeader{acquire: func() (int64, bool, error) { return 1, held, nil }}
		d := &fakeDispatcher{active: func() bool { return active }, dispatch: func() (bool, error) { return false, nil }, pendingCount: 7, pendingAge: 61}
		l, reader := testLoop(t, ld, d)
		for _, want := range []float64{7, 0} {
			l.cycle(t.Context(), t.Context())
			var rm metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &rm); err != nil {
				t.Fatal(err)
			}
			got := map[string]float64{}
			for _, scope := range rm.ScopeMetrics {
				for _, m := range scope.Metrics {
					switch m.Name {
					case "jammy_dispatcher_pending_instructions":
						got[m.Name] = float64(m.Data.(metricdata.Gauge[int64]).DataPoints[0].Value)
					case "jammy_dispatcher_oldest_pending_seconds":
						got[m.Name] = m.Data.(metricdata.Gauge[float64]).DataPoints[0].Value
					}
				}
			}
			wantAge := 0.0
			if want != 0 {
				wantAge = 61
			}
			if len(got) != 2 || got["jammy_dispatcher_pending_instructions"] != want || got["jammy_dispatcher_oldest_pending_seconds"] != wantAge {
				t.Fatalf("pending gauges %v, want %v and %v", got, want, wantAge)
			}
			held, active = !loseLeader, false
		}
	}
}

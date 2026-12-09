package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestRejectInvalidParityEnv(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "direct-db")
	t.Setenv("DATABASE_URL", "postgres://localhost/test")
	for name, value := range map[string]string{
		"HTTP_PORT": "0", "ADMIN_PORT": "0", "MAX_ACK_PENDING": "0",
		"PROCESSOR_MAX_DELIVER": "0", "ANOMALY_DROP_RATIO": "0", "CONSUMER_NAME": "",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, value)
			if _, err := load(); err == nil {
				t.Fatalf("accepted %s=%q", name, value)
			}
		})
	}
}

func TestLoadNamesInvalidNATSStreams(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "jetstream")
	t.Setenv("NATS_STREAMS", "stream,")
	_, err := load()
	if err == nil || !strings.HasPrefix(err.Error(), "invalid NATS_STREAMS: ") {
		t.Fatalf("load error = %v, want invalid NATS_STREAMS", err)
	}
}

func TestRejectDuplicateNATSStreams(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "jetstream")
	t.Setenv("NATS_STREAMS", "raw-a1,raw-a1")
	t.Setenv("NATS_URL", "nats://localhost:4222")
	t.Setenv("DATABASE_URL", "postgres://localhost/test")
	_, err := load()
	if err == nil || !strings.HasPrefix(err.Error(), "invalid NATS_STREAMS: ") {
		t.Fatalf("load error = %v, want duplicate NATS_STREAMS error", err)
	}
}

func TestLoadValidatesDatabaseAndNATSURL(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "direct-db")
	t.Setenv("DATABASE_URL", "")
	if _, err := load(); err == nil || err.Error() != "DATABASE_URL is required" {
		t.Fatalf("missing DATABASE_URL: got %v", err)
	}
	t.Setenv("DATABASE_URL", "://bad")
	if _, err := load(); err == nil || err.Error() != "invalid DATABASE_URL" {
		t.Fatalf("invalid DATABASE_URL: got %v", err)
	}
	t.Setenv("DATABASE_URL", "postgres://localhost/test")
	t.Setenv("DB_POOL_MAX", "0")
	if _, err := load(); err == nil || err.Error() != "DB_POOL_MAX must be positive and at least DB_POOL_MIN" {
		t.Fatalf("DB_POOL_MAX=0: got %v", err)
	}
	t.Setenv("DB_POOL_MAX", "10")
	if _, err := load(); err != nil {
		t.Fatalf("valid direct-db config failed: %v", err)
	}

	t.Setenv("PIPELINE_MODE", "jetstream")
	t.Setenv("NATS_STREAMS", "raw-a1,raw-a2")
	t.Setenv("NATS_URL", "")
	if _, err := load(); err == nil || err.Error() != "NATS_URL is required" {
		t.Fatalf("missing NATS_URL: got %v", err)
	}
	for _, value := range []string{"://bad", "https://localhost", "localhost:4222", "nats://:4222", "nats://localhost:65536", "nats://localhost:0", "nats://localhost,ws://localhost"} {
		t.Setenv("NATS_URL", value)
		if _, err := load(); err == nil || err.Error() != "invalid NATS_URL" {
			t.Fatalf("NATS_URL=%q: got %v, want invalid NATS_URL", value, err)
		}
	}
	t.Setenv("NATS_URL", "nats://localhost:4222")
	if _, err := load(); err != nil {
		t.Fatalf("valid jetstream config failed: %v", err)
	}
}

func TestProcessorScheduleAndFilter(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "direct-db")
	t.Setenv("DATABASE_URL", "postgres://localhost/test")
	loaded, err := load()
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}
	if loaded.maxDeliver != 10 {
		t.Fatalf("default maxDeliver = %d, want 10", loaded.maxDeliver)
	}
	cfg := settings{stateFlush: 19 * time.Second, consumer: "processor", maxPending: 17, maxDeliver: 10, ackWait: 5 * time.Second}
	c := cfg.consumerConfig("raw-test")
	if c.FilterSubject != "jammy.raw.raw-test" || c.MaxAckPending != 17 || c.MaxDeliver != 10 {
		t.Fatalf("consumer configuration: %+v", c)
	}
	if fetchWait != time.Second || idleDelay != 200*time.Millisecond || retryDelay != time.Second || assetRefreshInterval != time.Minute {
		t.Fatal("processor poll, retry or refresh timing differs from parity rules")
	}
	now := time.Now()
	if receivedLag(now, time.Time{}) != 0 || time.Duration(receivedLag(now, now.Add(-3*time.Second))) != 3*time.Second {
		t.Fatal("processor lag did not track the last processed row")
	}
}

type headerMsg struct {
	jetstream.Msg
	headers nats.Header
}

func (m headerMsg) Headers() nats.Header { return m.headers }

func TestStartBatchSpanExtractsTraceparentAndContextLogs(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = provider.Shutdown(t.Context()) })
	tracer := provider.Tracer("jammy.processor")

	const traceID = "00000000000000000000000000000042"
	const parentSpanID = "0000000000000023"
	for _, key := range []string{"traceparent", "Traceparent"} {
		msg := headerMsg{headers: nats.Header{
			key:           {"00-" + traceID + "-" + parentSpanID + "-01"},
			"Nats-Msg-Id": {"batch-1"},
		}}
		work, span := startBatchSpan(t.Context(), tracer, "raw-a1", []jetstream.Msg{msg})
		var buf bytes.Buffer
		logger, err := logx.New(&buf, "processor", config.Common{SiteID: "test", InstanceID: "i1", LogLevel: "info"})
		if err != nil {
			t.Fatal(err)
		}
		logger.WarnContext(work, "batch failure")
		span.End()

		var entry map[string]any
		if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
			t.Fatalf("log output %q: %v", buf.String(), err)
		}
		if entry["trace_id"] != traceID || entry["span_id"] == "" {
			t.Fatalf("expected trace context in log entry, got %v", entry)
		}
	}

	ended := recorder.Ended()
	if len(ended) != 2 {
		t.Fatalf("got %d spans, want 2", len(ended))
	}
	for _, s := range ended {
		if s.SpanKind() != trace.SpanKindConsumer || s.Parent().TraceID().String() != traceID || s.Parent().SpanID().String() != parentSpanID {
			t.Fatalf("unexpected span parent/kind: kind=%v parent=%v", s.SpanKind(), s.Parent())
		}
	}

	multi := []jetstream.Msg{
		headerMsg{headers: nats.Header{"traceparent": {"00-00000000000000000000000000000011-0000000000000012-01"}}},
		headerMsg{headers: nats.Header{"Traceparent": {"00-00000000000000000000000000000021-0000000000000022-01"}}},
	}
	_, batchSpan := startBatchSpan(t.Context(), tracer, "raw-a1", multi)
	batchSpan.End()
	ended = recorder.Ended()
	links := ended[len(ended)-1].Links()
	if len(links) != 2 || links[0].SpanContext.TraceID().String() != "00000000000000000000000000000011" || links[1].SpanContext.TraceID().String() != "00000000000000000000000000000021" {
		t.Fatalf("unexpected links: %+v", links)
	}
}

func TestObservationResetsLagWhenPendingZero(t *testing.T) {
	var src observation
	src.lag.Store(int64(5 * time.Second))
	updateSourceObservation(&src, 3)
	if src.pending.Load() != 3 || src.lag.Load() != int64(5*time.Second) {
		t.Fatalf("pending=%d lag=%d, want 3 and 5s", src.pending.Load(), src.lag.Load())
	}
	updateSourceObservation(&src, 0)
	if src.pending.Load() != 0 || src.lag.Load() != 0 {
		t.Fatalf("pending=%d lag=%d, want 0 and 0", src.pending.Load(), src.lag.Load())
	}
}

func TestAssetRefreshFailureClearsReadiness(t *testing.T) {
	refreshErr := errors.New("asset query failed")
	fail := func(context.Context) error { return refreshErr }
	ok := func(context.Context) error { return nil }

	var ready atomic.Bool
	var warn warnThrottle
	if err := refreshAssetCache(t.Context(), &ready, fail, &warn); !errors.Is(err, refreshErr) || ready.Load() {
		t.Fatalf("failure before first load returned %v, ready = %v, want not ready", err, ready.Load())
	}
	if err := refreshAssetCache(t.Context(), &ready, ok, &warn); err != nil || !ready.Load() {
		t.Fatalf("successful refresh returned %v, ready = %v", err, ready.Load())
	}
	if err := refreshAssetCache(t.Context(), &ready, fail, &warn); !errors.Is(err, refreshErr) || !ready.Load() {
		t.Fatalf("failure after first load returned %v, ready = %v, want ready kept", err, ready.Load())
	}
}

var (
	okPing    = func(context.Context) error { return nil }
	isPrimary = func(context.Context) (bool, error) { return true, nil }
)

func TestFencedClosesFetchGate(t *testing.T) {
	var db dbHealth
	db.check(t.Context(), time.Now(), okPing, isPrimary, func(context.Context) error { return leasefence.ErrFenced })
	if !db.reachable.Load() || db.writable.Load() || !db.fenced.Load() {
		t.Fatalf("fenced: reachable=%v writable=%v fenced=%v", db.reachable.Load(), db.writable.Load(), db.fenced.Load())
	}
	if canConsume(db.reachable.Load(), db.writable.Load(), true, true) {
		t.Fatal("fenced worker would fetch")
	}
	sources := make([]observation, 1)
	sources[0].ready.Store(standby(db.reachable.Load(), db.fenced.Load(), true, true))
	okStream := func(context.Context, string) error { return nil }
	if !checkDependencies(t.Context(), db.reachable.Load(), true, sources, []string{"raw-a1"}, true, okStream, okPing) {
		t.Fatal("fenced standby is not ready")
	}

	// Prepare reruns on every pass while fenced, so the gate reopens when the fence lifts.
	db.check(t.Context(), time.Now(), okPing, isPrimary, okPing)
	if !db.writable.Load() || db.fenced.Load() {
		t.Fatalf("fence lifted: writable=%v fenced=%v", db.writable.Load(), db.fenced.Load())
	}
}

func TestReplicaOrUnreachableDBClosesGate(t *testing.T) {
	var db dbHealth
	db.check(t.Context(), time.Now(), okPing, func(context.Context) (bool, error) { return false, nil }, okPing)
	if !db.reachable.Load() || db.writable.Load() {
		t.Fatalf("replica: reachable=%v writable=%v", db.reachable.Load(), db.writable.Load())
	}
	db.check(t.Context(), time.Now(), func(context.Context) error { return errors.New("down") }, isPrimary, okPing)
	if db.reachable.Load() || db.writable.Load() {
		t.Fatalf("down: reachable=%v writable=%v", db.reachable.Load(), db.writable.Load())
	}
	db.check(t.Context(), time.Now(), okPing, isPrimary, func(context.Context) error { return errors.New("ddl failed") })
	if !db.reachable.Load() || db.writable.Load() {
		t.Fatalf("prepare failed: reachable=%v writable=%v", db.reachable.Load(), db.writable.Load())
	}
}

func TestCommitFailureClosesGateUntilHealthCheck(t *testing.T) {
	var db dbHealth
	prepares := 0
	prepare := func(context.Context) error { prepares++; return nil }
	now := time.Now()
	db.check(t.Context(), now, okPing, isPrimary, prepare)
	if !db.writable.Load() || prepares != 1 {
		t.Fatalf("healthy: writable=%v prepares=%d", db.writable.Load(), prepares)
	}
	db.commitFailed(errors.New("connection reset"))
	if db.writable.Load() || canConsume(db.reachable.Load(), db.writable.Load(), true, true) {
		t.Fatal("gate still open after commit failure")
	}
	db.check(t.Context(), now.Add(time.Second), okPing, isPrimary, prepare)
	if !db.writable.Load() || prepares != 1 {
		t.Fatalf("after health check: writable=%v prepares=%d, want reopened without extra Prepare", db.writable.Load(), prepares)
	}
	db.commitFailed(leasefence.ErrFenced)
	db.check(t.Context(), now.Add(2*time.Second), okPing, isPrimary, func(context.Context) error { return leasefence.ErrFenced })
	if db.writable.Load() || !db.fenced.Load() {
		t.Fatal("fenced commit did not keep the gate closed")
	}
}

func TestFlushAtShutdownRetriesWithinDeadline(t *testing.T) {
	calls := 0
	flush := func(ctx context.Context) error {
		calls++
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("flush context has no deadline")
		}
		if calls < 3 {
			return errors.New("db unavailable")
		}
		return nil
	}
	start := time.Now()
	stopBy := start.Add(10 * time.Second)
	if err := flushAtShutdown(stopBy.Add(-flushStopMargin), flush, func() int { return 1 }); err != nil {
		t.Fatalf("flushAtShutdown = %v", err)
	}
	if calls != 3 || time.Since(start) < 1500*time.Millisecond || time.Now().After(stopBy) {
		t.Fatalf("calls=%d elapsed=%v", calls, time.Since(start))
	}

	calls = 0
	fenced := func(context.Context) error { calls++; return leasefence.ErrFenced }
	if err := flushAtShutdown(time.Now().Add(5*time.Second), fenced, func() int { return 1 }); err != nil || calls != 1 {
		t.Fatalf("fenced flush: err=%v calls=%d, want nil after one call", err, calls)
	}

	down := errors.New("still down")
	start = time.Now()
	deadline := start.Add(time.Second)
	if err := flushAtShutdown(deadline, func(context.Context) error { return down }, func() int { return 4 }); !errors.Is(err, down) {
		t.Fatalf("persistent failure returned %v", err)
	}
	if time.Now().After(deadline.Add(100 * time.Millisecond)) {
		t.Fatalf("flush retries ran past deadline: %v", time.Since(start))
	}
}

func TestWaitUntilStopsAtDeadline(t *testing.T) {
	var wg sync.WaitGroup
	release := make(chan struct{})
	wg.Go(func() { <-release })
	if waitUntil(&wg, time.Now().Add(50*time.Millisecond)) {
		t.Fatal("waitUntil reported finished while worker runs")
	}
	close(release)
	if !waitUntil(&wg, time.Now().Add(time.Second)) {
		t.Fatal("waitUntil did not see worker finish")
	}
}

func TestWarnThrottle(t *testing.T) {
	var w warnThrottle
	now := time.Now()
	a, b := errors.New("a"), errors.New("b")
	if !w.allow(now, a) || w.allow(now.Add(29*time.Second), a) || !w.allow(now.Add(30*time.Second), a) || !w.allow(now.Add(31*time.Second), b) {
		t.Fatal("throttle did not log once per 30s per repeated error")
	}
}

func TestCheckDependenciesLiveChecks(t *testing.T) {
	sources := make([]observation, 1)
	sources[0].ready.Store(true)
	failPing := func(context.Context) error { return errors.New("pg down") }
	okStream := func(context.Context, string) error { return nil }
	failStream := func(context.Context, string) error { return errors.New("stream missing") }

	if !checkDependencies(t.Context(), true, true, sources, []string{"raw-a1"}, true, okStream, okPing) {
		t.Fatal("expected ready when all live checks pass")
	}
	if checkDependencies(t.Context(), true, true, sources, []string{"raw-a1"}, true, okStream, failPing) {
		t.Fatal("expected unready when live DB ping fails")
	}
	if checkDependencies(t.Context(), true, true, sources, []string{"raw-a1"}, true, failStream, okPing) {
		t.Fatal("expected unready when live stream check fails")
	}
	if checkDependencies(t.Context(), true, true, sources, []string{"raw-a1"}, false, okStream, okPing) {
		t.Fatal("expected unready when NATS is disconnected")
	}
}

func TestLoadIngestDecodeLimit(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "jetstream")
	t.Setenv("DATABASE_URL", "postgres://localhost/test")
	t.Setenv("NATS_URL", "nats://localhost")
	t.Setenv("NATS_STREAMS", "raw-a1")
	t.Setenv("INGEST_MAX_DECOMPRESSED_BYTES_FILE", "")
	for _, tc := range []struct {
		value string
		want  int64
	}{{"", 64 << 20}, {"96MiB", 96 << 20}, {"0", 0}, {"invalid", 0}} {
		t.Setenv("INGEST_MAX_DECOMPRESSED_BYTES", tc.value)
		if tc.value == "" {
			if err := os.Unsetenv("INGEST_MAX_DECOMPRESSED_BYTES"); err != nil {
				t.Fatal(err)
			}
		}
		cfg, err := load()
		if tc.want == 0 {
			if err == nil || !strings.Contains(err.Error(), "INGEST_MAX_DECOMPRESSED_BYTES") {
				t.Fatalf("value %q: got %v", tc.value, err)
			}
		} else if err != nil || cfg.decodeLimit != tc.want {
			t.Fatalf("value %q: limit=%d, error=%v", tc.value, cfg.decodeLimit, err)
		}
	}
}

// captureLogs routes the default slog logger into a buffer and returns the decoded lines.
func captureLogs(t *testing.T) func() []map[string]any {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return func() []map[string]any {
		var entries []map[string]any
		for line := range strings.Lines(buf.String()) {
			var entry map[string]any
			if err := json.Unmarshal([]byte(line), &entry); err != nil {
				t.Fatal(err)
			}
			entries = append(entries, entry)
		}
		return entries
	}
}

func TestDBHealthLogsTransitionsOnce(t *testing.T) {
	logs := captureLogs(t)
	var db dbHealth
	down := func(context.Context) error { return errors.New("connection refused") }
	now := time.Now()
	db.check(t.Context(), now, down, isPrimary, okPing)
	db.check(t.Context(), now, down, isPrimary, okPing) // same state: no new line
	entries := logs()
	if len(entries) != 1 || entries[0]["level"] != "WARN" || entries[0]["msg"] != "Database health changed" ||
		entries[0]["state"] != "unreachable" || entries[0]["error"] != "connection refused" {
		t.Fatalf("unreachable logs = %v", entries)
	}
	db.check(t.Context(), now, okPing, isPrimary, func(context.Context) error { return errors.New("partition ddl failed") })
	db.check(t.Context(), now, okPing, isPrimary, okPing)
	entries = logs()
	if len(entries) != 3 || entries[1]["state"] != "not_writable" || entries[1]["error"] != "partition ddl failed" ||
		entries[2]["level"] != "INFO" || entries[2]["state"] != "ok" || entries[2]["previous"] != "not_writable" {
		t.Fatalf("recovery logs = %v", entries)
	}
	db.check(t.Context(), now.Add(11*time.Minute), okPing, isPrimary, func(context.Context) error { return leasefence.ErrFenced })
	entries = logs()
	if len(entries) != 4 || entries[3]["state"] != "fenced" {
		t.Fatalf("fence logs = %v", entries)
	}
}

func TestAssetRefreshLogsFirstFailureAndRecoveryOnce(t *testing.T) {
	logs := captureLogs(t)
	fail := func(context.Context) error { return errors.New("asset query failed") }
	ok := func(context.Context) error { return nil }
	var ready atomic.Bool
	var warn warnThrottle
	_ = refreshAssetCache(t.Context(), &ready, fail, &warn)
	_ = refreshAssetCache(t.Context(), &ready, fail, &warn) // throttled
	entries := logs()
	if len(entries) != 1 || entries[0]["level"] != "WARN" || entries[0]["error"] != "asset query failed" {
		t.Fatalf("first failure logs = %v", entries)
	}
	_ = refreshAssetCache(t.Context(), &ready, ok, &warn)
	_ = refreshAssetCache(t.Context(), &ready, ok, &warn) // steady state: silent
	entries = logs()
	if len(entries) != 2 || entries[1]["level"] != "INFO" || entries[1]["msg"] != "Asset cache refresh recovered" {
		t.Fatalf("recovery logs = %v", entries)
	}
}

func TestStartupSummaryHasNoSecrets(t *testing.T) {
	t.Setenv("SITE_ID", "site-a")
	t.Setenv("PIPELINE_MODE", "jetstream")
	t.Setenv("NATS_URL", "nats://user:natspass@nats:4222")
	t.Setenv("NATS_STREAMS", "raw-a1,raw-a2")
	t.Setenv("DATABASE_URL", "postgres://u:dbpass@db/x")
	t.Setenv("DB_POOL_MAX", "6")
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	attrs := cfg.summary()
	got := map[string]any{}
	for i := 0; i+1 < len(attrs); i += 2 {
		got[attrs[i].(string)] = attrs[i+1]
	}
	for key, want := range map[string]any{"site": "site-a", "mode": "jetstream", "consumer": "processor", "db_pool_max": 6, "write_fence": false} {
		if got[key] != want {
			t.Fatalf("summary[%q] = %v, want %v (all: %v)", key, got[key], want, got)
		}
	}
	if fmt.Sprint(got["streams"]) != "[raw-a1 raw-a2]" {
		t.Fatalf("streams = %v", got["streams"])
	}
	if text := fmt.Sprint(attrs...); strings.Contains(text, "natspass") || strings.Contains(text, "dbpass") {
		t.Fatalf("summary leaks a secret: %s", text)
	}
}

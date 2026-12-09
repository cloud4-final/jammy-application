package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/ingest-go/internal/server"
	"github.com/cloud4-final/jammy-application/libs/go/gate"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/sdk/metric"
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

func (b *lockedBuffer) entries(t *testing.T) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var entries []map[string]any
	for line := range strings.Lines(b.buf.String()) {
		var entry map[string]any
		mustOK(t, json.Unmarshal([]byte(line), &entry))
		entries = append(entries, entry)
	}
	return entries
}

// captureLogs routes the default logger, at Debug level, into a buffer.
func captureLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	logs := &lockedBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}

func find(entries []map[string]any, msg string) map[string]any {
	for _, entry := range entries {
		if entry["msg"] == msg {
			return entry
		}
	}
	return nil
}

// eventCounts returns jammy_ingest_events by "result/reason".
func eventCounts(t *testing.T, reader *metric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	mustOK(t, reader.Collect(t.Context(), &rm))
	counts := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "jammy_ingest_events" {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := point.Attributes.Value("result")
				reason, _ := point.Attributes.Value("reason")
				counts[result.AsString()+"/"+reason.AsString()] += point.Value
			}
		}
	}
	return counts
}

func meteredIntake(t *testing.T, sink server.Sink, inflight int) (*server.Intake, *metric.ManualReader) {
	t.Helper()
	meter, reader := meterReader(t)
	handler, err := server.New(server.Config{
		Instance: "ingress-1", MaxBody: 16 << 20, MaxDecoded: 64 << 20, InflightBytes: 768 << 20, Inflight: inflight,
		Gate: gate.Config{MaxPast: 24 * time.Hour, MaxFuture: 5 * time.Minute},
	}, sink, meter)
	mustOK(t, err)
	handler.SetReady(true)
	return handler, reader
}

func TestEventCountersStartAtZero(t *testing.T) {
	_, reader := meteredIntake(t, failingSink{}, 1)
	counts := eventCounts(t, reader)
	for _, key := range []string{"accepted/", "too_large/", "canceled/", "rejected/bad_event_id", "rejected/out_of_range", "rejected/duplicate_in_batch"} {
		if value, ok := counts[key]; !ok || value != 0 {
			t.Fatalf("series %q = %d (present %v), want 0 present; all: %v", key, value, ok, counts)
		}
	}
}

func TestMaxPayloadIs413NotRetryable(t *testing.T) {
	logs := captureLogs(t)
	h, reader := meteredIntake(t, failingSink{fmt.Errorf("publish: %w", nats.ErrMaxPayload)}, 1)
	body := marshal(t, sample())
	r := post(h, body, protobuf, "")
	if r.Code != http.StatusRequestEntityTooLarge || r.Header().Get("Retry-After") != "" {
		t.Fatalf("got %d %v: %s", r.Code, r.Header(), r.Body)
	}
	var doc map[string]any
	mustOK(t, json.Unmarshal(r.Body.Bytes(), &doc))
	if detail, _ := doc["detail"].(string); !strings.Contains(detail, "max payload") || strings.Contains(detail, "retry") {
		t.Fatalf("problem detail = %v", doc["detail"])
	}
	entry := find(logs.entries(t), "Batch exceeds storage max payload")
	if entry == nil || entry["level"] != "WARN" || entry["batch_id"] != "batch-1" || entry["size"] != float64(len(body)) {
		t.Fatalf("log = %v", entry)
	}
	if find(logs.entries(t), "Batch storage failed") != nil {
		t.Fatal("max payload also logged as storage failure")
	}
	if got := eventCounts(t, reader)["too_large/"]; got != int64(len(sample().Events)) {
		t.Fatalf("too_large = %d", got)
	}
}

func TestClientCancelIsNotStorageFailure(t *testing.T) {
	logs := captureLogs(t)
	ctx, cancel := context.WithCancel(t.Context())
	sink := cancelingSink{cancel}
	h, reader := meteredIntake(t, sink, 1)
	req := httptest.NewRequest(http.MethodPost, "/v1/batches", bytes.NewReader(marshal(t, sample()))).WithContext(ctx)
	req.Header.Set("Content-Type", protobuf)
	resp := httptest.NewRecorder()
	h.ServeHTTP(resp, req)
	if resp.Code != 499 {
		t.Fatalf("got %d, want 499", resp.Code)
	}
	entries := logs.entries(t)
	if find(entries, "Batch storage failed") != nil {
		t.Fatalf("client cancel logged as storage failure: %v", entries)
	}
	if entry := find(entries, "Batch storage canceled by client"); entry == nil || entry["level"] != "DEBUG" || entry["batch_id"] != "batch-1" {
		t.Fatalf("cancel log = %v", entry)
	}
	if got := eventCounts(t, reader)["canceled/"]; got != int64(len(sample().Events)) {
		t.Fatalf("canceled = %d", got)
	}
}

type cancelingSink struct{ cancel context.CancelFunc }

func (s cancelingSink) Store(ctx context.Context, _ server.Batch) (bool, error) {
	s.cancel()
	<-ctx.Done()
	return false, fmt.Errorf("publish: %w", ctx.Err())
}

func TestRejectionsLogAtDebug(t *testing.T) {
	logs := captureLogs(t)
	h := intake(t, failingSink{}, 1)
	h.SetReady(true)
	if r := post(h, []byte{0xff, 0xff}, protobuf, ""); r.Code != 400 {
		t.Fatalf("got %d", r.Code)
	}
	entry := find(logs.entries(t), "Batch rejected")
	if entry == nil || entry["level"] != "DEBUG" || entry["status"] != float64(400) || entry["reason"] != "decode_failed" || entry["error"] == nil {
		t.Fatalf("400 log = %v", entry)
	}

	sink := blockedSink{make(chan struct{}), make(chan struct{})}
	busy := intake(t, sink, 1)
	busy.SetReady(true)
	body := marshal(t, sample())
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- post(busy, body, protobuf, "") }()
	<-sink.entered
	if r := post(busy, body, protobuf, ""); r.Code != 429 {
		t.Fatalf("got %d", r.Code)
	}
	close(sink.release)
	<-done
	found := false
	for _, entry := range logs.entries(t) {
		if entry["msg"] == "Batch rejected" && entry["status"] == float64(429) && entry["reason"] == "inflight_limit" && entry["level"] == "DEBUG" {
			found = true
		}
	}
	if !found {
		t.Fatalf("no 429 debug log: %v", logs.entries(t))
	}
}

type flipBackend struct{ prepareErr error }

func (b *flipBackend) Store(context.Context, server.Batch) (bool, error) { return false, nil }
func (b *flipBackend) Prepare(context.Context) error                     { return b.prepareErr }
func (b *flipBackend) Check(context.Context) bool                        { return true }

func TestMaintainLogsReadyOnRecovery(t *testing.T) {
	logs := captureLogs(t)
	h := intake(t, &flipBackend{}, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go h.Maintain(ctx, &flipBackend{})
	await(t, func() bool { return find(logs.entries(t), "Storage dependency ready") != nil })
	if entry := find(logs.entries(t), "Storage dependency ready"); entry["level"] != "INFO" {
		t.Fatalf("level = %v", entry["level"])
	}
}

// TestOversizeBatchAgainstRealBrokerIs413 sends a valid batch above the broker's
// default 1 MiB max_payload and expects a final 413, not a retryable 503.
func TestOversizeBatchAgainstRealBrokerIs413(t *testing.T) {
	h, _ := stream(t, testRawMaxBytes)
	batch := sample()
	now := time.Now().UnixMilli()
	pad := strings.Repeat("x", 64)
	for i := 0; i < 9999; i++ {
		batch.Events = append(batch.Events, &pb.Event{
			EventId: fmt.Sprintf("event-%d", i+2), RoutingKey: "asset-1", Profile: "synth-small", SchemaVersion: 1, EventTimeUnixMs: now,
			Attrs: map[string]string{pad: pad, pad[1:]: pad},
		})
	}
	r := post(h, marshal(t, batch), protobuf, "")
	if r.Code != http.StatusRequestEntityTooLarge || r.Header().Get("Retry-After") != "" {
		t.Fatalf("got %d %v: %s", r.Code, r.Header(), r.Body)
	}
}

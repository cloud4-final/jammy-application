package sinkjs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// scriptedJS answers each PublishMsg with the next scripted error (nil = ok);
// a nil script entry after the end blocks until the attempt context ends.
type scriptedJS struct {
	jetstream.JetStream
	mu      sync.Mutex
	results []error
	block   bool
}

func (j *scriptedJS) PublishMsg(ctx context.Context, _ *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	j.mu.Lock()
	if j.block {
		j.mu.Unlock()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	err := j.results[0]
	j.results = j.results[1:]
	j.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &jetstream.PubAck{}, nil
}

func capture(t *testing.T) func() []map[string]any {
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

// counts returns one counter's value by its "reason" label ("" when unlabelled).
func counts(t *testing.T, reader *sdkmetric.ManualReader, name string) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				reason, _ := point.Attributes.Value("reason")
				out[reason.AsString()] += point.Value
			}
		}
	}
	return out
}

func newTestSink(t *testing.T, js jetstream.JetStream, retryTotal time.Duration) (*Sink, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	sink, err := New(js, nil, "raw-a1", time.Hour, 1<<20, time.Hour, 1<<20, 1, 1,
		jetstream.LimitsPolicy, jetstream.DiscardNew, retryTotal, provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return sink, reader
}

func TestPublishRetryIsLoggedAndCounted(t *testing.T) {
	logs := capture(t)
	sink, reader := newTestSink(t, &scriptedJS{results: []error{jetstream.ErrNoStreamResponse, nil}}, 3*time.Second)
	msg := nats.NewMsg("jammy.raw.raw-a1")
	msg.Header.Set("Nats-Msg-Id", "batch-7")
	if _, err := sink.publish(t.Context(), msg, "raw-a1"); err != nil {
		t.Fatal(err)
	}
	if got := counts(t, reader, "jammy_ingest_publish_retries"); got["no_responders"] != 1 || got["timeout"] != 0 {
		t.Fatalf("retries = %v", got)
	}
	var entry map[string]any
	for _, candidate := range logs() {
		if candidate["msg"] == "Publish retry" {
			entry = candidate
		}
	}
	if entry == nil || entry["level"] != "WARN" || entry["batch_id"] != "batch-7" || entry["stream"] != "raw-a1" ||
		entry["reason"] != "no_responders" || entry["error"] == nil {
		t.Fatalf("retry log = %v", entry)
	}
}

func TestPublishAckTimeoutAfterPossibleStoreIsLoggedAndCounted(t *testing.T) {
	logs := capture(t)
	sink, reader := newTestSink(t, &scriptedJS{block: true}, 1500*time.Millisecond)
	msg := nats.NewMsg("jammy.raw.raw-a1")
	msg.Header.Set("Nats-Msg-Id", "batch-8")
	if _, err := sink.publish(t.Context(), msg, "raw-a1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("publish error = %v", err)
	}
	if got := counts(t, reader, "jammy_ingest_publish_retries"); got["timeout"] != 1 {
		t.Fatalf("retries = %v", got)
	}
	if got := counts(t, reader, "jammy_ingest_publish_unconfirmed"); got[""] != 1 {
		t.Fatalf("unconfirmed = %v", got)
	}
	var entry map[string]any
	for _, candidate := range logs() {
		if candidate["msg"] == "Publish not confirmed; batch may be stored" {
			entry = candidate
		}
	}
	if entry == nil || entry["level"] != "WARN" || entry["batch_id"] != "batch-8" || entry["stored"] != true {
		t.Fatalf("unconfirmed log = %v", entry)
	}
}

func TestQuarantineFailureCounterStartsAtZero(t *testing.T) {
	_, reader := newTestSink(t, nil, time.Second)
	got := counts(t, reader, "jammy_ingest_quarantine_failures")
	for _, reason := range []string{"bad_event_id", "bad_payload", "duplicate_in_batch"} {
		if value, ok := got[reason]; !ok || value != 0 {
			t.Fatalf("quarantine failures = %v, want %q present at 0", got, reason)
		}
	}
	retries := counts(t, reader, "jammy_ingest_publish_retries")
	if _, ok := retries["timeout"]; !ok {
		t.Fatalf("publish retries not pre-initialised: %v", retries)
	}
}

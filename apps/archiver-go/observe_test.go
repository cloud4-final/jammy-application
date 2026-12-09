package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/config"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func counterValues(t *testing.T, reader *sdkmetric.ManualReader, name, label string) map[string]int64 {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != name {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				value, _ := point.Attributes.Value(attribute.Key(label))
				out[value.AsString()] = point.Value
			}
		}
	}
	return out
}

func TestArchiveMetricsSealsAndCommits(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	metrics, err := newArchiveMetrics(meter, []string{"raw-a1", "raw-a2"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	seals := counterValues(t, reader, "jammy_archiver_seals", "result")
	for _, result := range []string{"ok", "conflict", "error"} {
		if v, ok := seals[result]; !ok || v != 0 {
			t.Fatalf("seals before any seal = %v, want %s pre-initialised to 0", seals, result)
		}
	}
	for _, name := range []string{"jammy_archiver_messages", "jammy_archiver_rows"} {
		got := counterValues(t, reader, name, "stream_name")
		if v, ok := got["raw-a1"]; !ok || v != 0 {
			t.Fatalf("%s before any commit = %v, want raw-a1 pre-initialised to 0", name, got)
		}
	}

	metrics.seal(ctx, "ok")
	metrics.seal(ctx, "ok")
	metrics.seal(ctx, "conflict")
	metrics.committed(ctx, "raw-a1", 3, 6)
	if got := counterValues(t, reader, "jammy_archiver_seals", "result"); got["ok"] != 2 || got["conflict"] != 1 || got["error"] != 0 {
		t.Fatalf("seals = %v, want ok=2 conflict=1 error=0", got)
	}
	if got := counterValues(t, reader, "jammy_archiver_messages", "stream_name"); got["raw-a1"] != 3 || got["raw-a2"] != 0 {
		t.Fatalf("messages = %v, want raw-a1=3", got)
	}
	if got := counterValues(t, reader, "jammy_archiver_rows", "stream_name"); got["raw-a1"] != 6 {
		t.Fatalf("rows = %v, want raw-a1=6", got)
	}
}

func TestLogStartupSummaryHasNoSecrets(t *testing.T) {
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	cfg := settings{Common: config.Common{SiteID: "jammy-a", PipelineMode: "jetstream"},
		streams: []string{"raw-a1"}, consumer: "archiver", bucket: "jammy-meter", s3Prefix: "jammy-a/",
		flushInterval: 10 * time.Second, lateness: 10 * time.Minute, ackWait: 90 * time.Second, flushBytes: 64 << 20}
	t.Setenv("AWS_SECRET_ACCESS_KEY", "super-secret-value")
	t.Setenv("NATS_URL", "nats://user:pw-secret@host:4222")

	logStartup(context.Background(), cfg)

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("startup log is not one JSON line: %v: %s", err, buf.String())
	}
	if record["msg"] != "Archiver started" || record["level"] != "INFO" || record["site"] != "jammy-a" ||
		record["mode"] != "jetstream" || record["bucket"] != "jammy-meter" || record["flush_bytes"] != float64(64<<20) {
		t.Fatalf("startup log = %v", record)
	}
	if strings.Contains(buf.String(), "secret") {
		t.Fatalf("startup log leaks a secret: %s", buf.String())
	}
}

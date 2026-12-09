package publish

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &logs
}

func TestPublishSuccessLogsMinuteAndObjectCount(t *testing.T) {
	logs := captureLogs(t)
	counter, _ := newCounter(t)
	publisher := New(&fakeDB{rows: tenantRows()}, newStore(), bucket, "", "portal", counter)
	if result := publisher.PublishOnce(t.Context(), testMinute.Add(time.Minute+settleDelay)); result != "ok" {
		t.Fatalf("result=%s", result)
	}
	line := logs.String()
	for _, want := range []string{"level=INFO", `msg="portal minute published"`, "minute=2026-11-23T01:00:00+00:00", "tenants=2", "objects=4"} {
		if !strings.Contains(line, want) {
			t.Fatalf("log %q lacks %q", line, want)
		}
	}
}

func TestSkippedMinuteLogsInfo(t *testing.T) {
	logs := captureLogs(t)
	counter, _ := newCounter(t)
	publisher := New(&fakeDB{}, newStore(), bucket, "", "portal", counter)
	publisher.PublishOnce(t.Context(), testMinute.Add(time.Minute+settleDelay))
	line := logs.String()
	for _, want := range []string{"level=INFO", `msg="portal minute skipped"`, "minute=2026-11-23T01:00:00+00:00", `reason="no summary rows"`} {
		if !strings.Contains(line, want) {
			t.Fatalf("log %q lacks %q", line, want)
		}
	}
}

func collectMetrics(t *testing.T, reader sdkmetric.Reader) metricdata.ResourceMetrics {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	return data
}

func TestLastPublishedMinuteGauge(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	counter, _ := newCounter(t)
	publisher := New(&fakeDB{rows: tenantRows()}, newStore(), bucket, "", "portal", counter)
	if err := publisher.ObserveLastMinute(meter); err != nil {
		t.Fatal(err)
	}
	gauge := func() (int64, bool) {
		for _, scope := range collectMetrics(t, reader).ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == "jammy_portal_publish_last_minute_seconds" {
					points := m.Data.(metricdata.Gauge[int64]).DataPoints
					if len(points) == 1 {
						return points[0].Value, true
					}
				}
			}
		}
		return 0, false
	}
	if _, present := gauge(); present {
		t.Fatal("gauge must not report before the first published minute")
	}
	publisher.PublishOnce(t.Context(), testMinute.Add(time.Minute+settleDelay))
	if value, present := gauge(); !present || value != testMinute.Unix() {
		t.Fatalf("gauge=%d present=%v want %d", value, present, testMinute.Unix())
	}
}

func TestCountersPreInitialisedToZero(t *testing.T) {
	counter, counts := newCounter(t)
	publisher := New(&fakeDB{}, newStore(), bucket, "", "portal", counter)
	publisher.InitCounters(t.Context())
	got := counts()
	for _, result := range []string{"ok", "skipped", "error"} {
		if value, present := got[result]; !present || value != 0 {
			t.Fatalf("counts=%v lacks zero for %s", got, result)
		}
	}
}

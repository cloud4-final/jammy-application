package obs_test

import (
	"context"
	"net/http/httptest"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	lognoop "go.opentelemetry.io/otel/log/noop"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestSetupPropagatesTraceContextAndBaggage(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	previous := otel.GetTextMapPropagator()
	t.Cleanup(func() { otel.SetTextMapPropagator(previous) })
	_, shutdown, err := obs.Setup("ingest", config.Common{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })
	input := propagation.MapCarrier{
		"traceparent": "00-00000000000000000000000000000042-0000000000000023-01",
		"baggage":     "site=site-a",
	}
	propagator := otel.GetTextMapPropagator()
	ctx := propagator.Extract(context.Background(), input)
	output := propagation.MapCarrier{}
	propagator.Inject(ctx, output)
	for key, value := range input {
		if output[key] != value {
			t.Errorf("%s = %q, want %q", key, output[key], value)
		}
	}
}

func TestSetupInitializesTracerWithoutOTLPEndpoint(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT_FILE", "")
	prevTracer := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	otel.SetTracerProvider(noop.NewTracerProvider())
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTracer)
		otel.SetTextMapPropagator(prevProp)
	})
	_, shutdown, err := obs.Setup("ingest", config.Common{SiteID: "site-a", InstanceID: "ingest-a1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })

	ctx, span := otel.Tracer("ingest").Start(context.Background(), "op")
	defer span.End()
	if !span.SpanContext().IsValid() {
		t.Fatal("expected valid SpanContext when OTLP export is disabled")
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if carrier["traceparent"] == "" {
		t.Fatal("expected traceparent header to be injected")
	}
}

func TestSetupLogsExporterNoneKeepsLoggerProvider(t *testing.T) {
	for _, tc := range []struct {
		value    string
		replaced bool
	}{{"none", false}, {"", true}} {
		t.Run("OTEL_LOGS_EXPORTER="+tc.value, func(t *testing.T) {
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317")
			t.Setenv("OTEL_LOGS_EXPORTER", tc.value)
			prevTracer := otel.GetTracerProvider()
			prevLogger := otel.GetLoggerProvider()
			sentinel := lognoop.NewLoggerProvider()
			otel.SetLoggerProvider(sentinel)
			t.Cleanup(func() {
				otel.SetTracerProvider(prevTracer)
				otel.SetLoggerProvider(prevLogger)
			})
			_, shutdown, err := obs.Setup("dispatcher", config.Common{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = shutdown(context.Background()) })
			if replaced := otel.GetLoggerProvider() != sentinel; replaced != tc.replaced {
				t.Fatalf("logger provider replaced = %v, want %v", replaced, tc.replaced)
			}
		})
	}
}

func TestMetricsDurationBuckets(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	meter, shutdown, err := obs.Setup("ingest", config.Common{SiteID: "site-a", InstanceID: "ingest-a1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	histogram, err := meter.Float64Histogram("http.server.request.duration", metric.WithUnit("s"))
	if err != nil {
		t.Fatal(err)
	}
	sampled := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	}))
	histogram.Record(sampled, 0.004, metric.WithAttributes(
		attribute.String("http.request.method", "POST"),
		attribute.String("http.route", "/v1/instructions/{id}"),
		attribute.Int("http.response.status_code", 202),
		attribute.String("batch_id", "forbidden"),
	))
	duration, err := meter.Float64Histogram("jammy_x_duration", metric.WithUnit("s"))
	if err != nil {
		t.Fatal(err)
	}
	duration.Record(sampled, 0.004, metric.WithAttributes(
		attribute.String("result", "stored"),
		attribute.String("http.route", "/must-not-appear"),
	))
	counter, err := meter.Int64Counter("jammy_ingest_events_total")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(sampled, 1, metric.WithAttributes(
		attribute.String("result", "accepted"),
		attribute.String("table", "commands"),
		attribute.String("duplicate", "false"),
		attribute.String("stage", "poll"),
		attribute.String("http.route", "/must-not-appear"),
	))
	response := httptest.NewRecorder()
	request := httptest.NewRequest("GET", "/metrics", nil)
	request.Header.Set("Accept", "application/openmetrics-text; version=1.0.0")
	admin.New(9090, nil).ServeHTTP(response, request)
	if strings.Contains(response.Body.String(), "batch_id") || strings.Contains(response.Body.String(), "/must-not-appear") {
		t.Fatalf("high-cardinality label exported: %s", response.Body.String())
	}
	for _, fragment := range []string{
		`service="ingest"`, `instance="ingest-a1"`, `site="site-a"`, `http_request_method="POST"`, `http_route="/v1/instructions/{id}"`,
		`http_response_status_code="202"`, `result="accepted"`, `result="stored"`,
		`table="commands"`, `duplicate="false"`, `stage="poll"`,
	} {
		if response.Code != 200 || !strings.Contains(response.Body.String(), fragment) {
			t.Fatalf("missing %s from status %d output: %s", fragment, response.Code, response.Body.String())
		}
	}
	plain := httptest.NewRecorder()
	admin.New(9090, nil).ServeHTTP(plain, httptest.NewRequest("GET", "/metrics", nil))
	for _, scrape := range []struct {
		format   string
		response *httptest.ResponseRecorder
		bounds   string
	}{
		{"OpenMetrics", response, "0.001 0.0025 0.005 0.01 0.025 0.05 0.1 0.25 0.5 1.0 2.5 5.0 10.0 +Inf"},
		{"Prometheus text", plain, "0.001 0.0025 0.005 0.01 0.025 0.05 0.1 0.25 0.5 1 2.5 5 10 +Inf"},
	} {
		if scrape.response.Code != 200 {
			t.Fatalf("%s scrape returned %d: %s", scrape.format, scrape.response.Code, scrape.response.Body.String())
		}
		want := strings.Fields(scrape.bounds)
		for _, name := range []string{"http_server_request_duration_seconds", "jammy_x_duration_seconds"} {
			pattern := regexp.MustCompile(`(?m)^` + name + `_bucket\{[^\n]*\ble="([^"]+)"`)
			var buckets []string
			for _, match := range pattern.FindAllStringSubmatch(scrape.response.Body.String(), -1) {
				buckets = append(buckets, match[1])
			}
			if !slices.Equal(buckets, want) {
				t.Errorf("%s %s buckets = %v, want %v", scrape.format, name, buckets, want)
			}
		}
	}
}

func TestMetricsIncludeGoAndProcessCollectors(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	_, shutdown, err := obs.Setup("ingest", config.Common{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })
	response := httptest.NewRecorder()
	obs.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	body := response.Body.String()
	for _, name := range []string{"go_goroutines", "go_memstats_alloc_bytes"} {
		if !strings.Contains(body, name) {
			t.Errorf("missing %s", name)
		}
	}
	if runtime.GOOS == "linux" && !strings.Contains(body, "process_cpu_seconds_total") {
		t.Error("missing process_cpu_seconds_total")
	}
}

func TestMetricsIncludeGoCPUClasses(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	_, shutdown, err := obs.Setup("ingest", config.Common{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })
	response := httptest.NewRecorder()
	obs.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	body := response.Body.String()
	for _, name := range []string{
		"go_cpu_classes_gc_total_cpu_seconds_total",
		"go_cpu_classes_total_cpu_seconds_total",
		"go_cpu_classes_idle_cpu_seconds_total",
		"go_memstats_alloc_bytes",
	} {
		if !strings.Contains(body, name) {
			t.Errorf("missing %s", name)
		}
	}
}

func TestMetricsKeepIngestLabel(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	meter, shutdown, err := obs.Setup("archiver", config.Common{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })
	counter, err := meter.Int64Counter("jammy_archiver_seal_conflicts")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(context.Background(), 1, metric.WithAttributes(attribute.String("ingest", "ingest-a1")))
	response := httptest.NewRecorder()
	obs.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(response.Body.String(), `ingest="ingest-a1"`) {
		t.Fatalf("ingest label dropped: %s", response.Body.String())
	}
}

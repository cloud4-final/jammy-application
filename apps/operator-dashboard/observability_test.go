package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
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

func assertContains(t *testing.T, text string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(text, want) {
			t.Fatalf("log %q lacks %q", text, want)
		}
	}
}

func TestDatabaseErrorLogsRouteAndError(t *testing.T) {
	logs := captureLogs(t)
	w := httptest.NewRecorder()
	queryResponse(w, "/api/overview", nil, errors.New("connection refused"))
	assertStatus(t, w, 503)
	assertContains(t, logs.String(), "level=WARN", `msg="query failed"`, "route=/api/overview", `error="connection refused"`)
}

func TestFailedBasicAuthLogsRemoteAddrAndKnownUserOnly(t *testing.T) {
	for _, tc := range []struct {
		user, password, wantUser string
	}{
		{"operator", "wrong-password", "user=operator"},
		{"stranger", "wrong-password", "user_known=false"},
		{"", "", "user_known=false"},
	} {
		logs := captureLogs(t)
		h := newApp(nil, testSettings(), nil)
		r := httptest.NewRequest(http.MethodGet, "/api/overview", nil)
		r.RemoteAddr = "192.0.2.7:4242"
		if tc.user != "" {
			r.SetBasicAuth(tc.user, tc.password)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertStatus(t, w, 401)
		line := logs.String()
		assertContains(t, line, "level=WARN", `msg="dashboard authentication failed"`, "remote_addr=192.0.2.7:4242", tc.wantUser)
		if strings.Contains(line, "wrong-password") || (tc.user == "stranger" && strings.Contains(line, "stranger")) {
			t.Fatalf("log leaks credentials: %s", line)
		}
	}
}

func TestSubmitAuditLogWithoutSecrets(t *testing.T) {
	logs := captureLogs(t)
	w := post(func(*http.Request) (*http.Response, error) { return upstreamReply(202, receipt), nil },
		freshDraft, "application/json", "http://dashboard", true)
	assertStatus(t, w, 202)
	line := logs.String()
	assertContains(t, line, "level=INFO", `msg="instruction submitted"`, "user=operator", "instruction_id=draft/one", "upstream_status=202")
	for _, secret := range []string{"password", string(testSettings().secret)} {
		if strings.Contains(line, secret) {
			t.Fatalf("log leaks %q: %s", secret, line)
		}
	}
}

func TestSubmitUpstreamErrorLogsWarn(t *testing.T) {
	logs := captureLogs(t)
	w := post(func(*http.Request) (*http.Response, error) { return nil, errors.New("dial tcp: refused") },
		freshDraft, "application/json", "http://dashboard", true)
	assertStatus(t, w, 502)
	assertContains(t, logs.String(), "level=WARN", `msg="instruction submit upstream failed"`, "user=operator",
		"instruction_id=draft/one", "dial tcp: refused")
}

func TestHTTPMetricsMiddlewareRecordsDuration(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	handler, err := instrument(meter, newApp(nil, testSettings(), nil))
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "/api/instructions/some/id", nil)
	handler.ServeHTTP(httptest.NewRecorder(), r) // 401: no credentials
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "http.server.request.duration" || m.Unit != "s" {
				continue
			}
			points := m.Data.(metricdata.Histogram[float64]).DataPoints
			if len(points) != 1 || points[0].Count != 1 {
				t.Fatalf("points=%v", points)
			}
			method, _ := points[0].Attributes.Value("http.request.method")
			route, _ := points[0].Attributes.Value("http.route")
			status, _ := points[0].Attributes.Value("http.response.status_code")
			if method.AsString() != "GET" || route.AsString() != "/api/instructions/" || status.AsInt64() != 401 {
				t.Fatalf("attrs=%v", points[0].Attributes)
			}
			return
		}
	}
	t.Fatal("http.server.request.duration not recorded")
}

func TestRequestDeadlines(t *testing.T) {
	ctx, cancel := requestContext(httptest.NewRequest(http.MethodGet, "/", nil))
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > 5*time.Second || time.Until(deadline) < 4*time.Second {
		t.Fatalf("deadline=%v ok=%v", deadline, ok)
	}
	if server := newServer(http.NotFoundHandler()); server.WriteTimeout <= 0 {
		t.Fatal("WriteTimeout must be set")
	}
}

func TestStartupSummaryLogsNoSecrets(t *testing.T) {
	logs := captureLogs(t)
	logStartup(testSettings(), 8080, 9090)
	line := logs.String()
	assertContains(t, line, "level=INFO", `msg="operator-dashboard started"`, "http_port=8080", "admin_port=9090", "users=1")
	for _, secret := range []string{"password", string(testSettings().secret)} {
		if strings.Contains(line, secret) {
			t.Fatalf("log leaks %q: %s", secret, line)
		}
	}
}

func TestStartupErrorIsPlainLine(t *testing.T) {
	var out bytes.Buffer
	logStartupError(&out, errors.New("DASHBOARD_USERS_FILE is required"))
	if got, want := out.String(), "DASHBOARD_USERS_FILE is required\n"; got != want {
		t.Fatalf("startup error output = %q, want %q", got, want)
	}
}

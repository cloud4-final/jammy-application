package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func captureLogs(t *testing.T, level slog.Level) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: level})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

func get(h http.Handler, path, user, password string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.RemoteAddr = "203.0.113.7:4242"
	if user != "" {
		req.SetBasicAuth(user, password)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestPortalLogsBadGateway(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		data       string
		err        error
		want       string
	}{
		{"status read error", "/status", "", errors.New("s3 down"), `"error":"s3 down"`},
		{"status bad json", "/status", "garbage", nil, `"key":"portal/tenant-a/latest.json"`},
		{"status tenant mismatch", "/status", `{"tenant_id":"tenant-b"}`, nil, `"tenant":"tenant-a"`},
		{"report read error", "/reports/latest", "", errors.New("s3 down"), `"key":"published/tenant-a/latest.json"`},
		{"report tenant mismatch", "/reports/latest", `{"tenant_id":"tenant-b","report":{}}`, nil, `"tenant":"tenant-a"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t, slog.LevelInfo)
			h := portal{
				users:        map[string]account{"alice": {Tenant: "tenant-a", Password: "hunter2"}},
				read:         func(context.Context, string, string) ([]byte, error) { return []byte(tc.data), tc.err },
				statusPrefix: "portal/", reportPrefix: "published/",
			}.handler()
			if rec := get(h, tc.path, "alice", "hunter2"); rec.Code != http.StatusBadGateway {
				t.Fatalf("status=%d", rec.Code)
			}
			out := logs.String()
			if !strings.Contains(out, `"level":"WARN"`) || !strings.Contains(out, `"msg":"portal read failed"`) || !strings.Contains(out, tc.want) {
				t.Fatalf("log = %s", out)
			}
			if !strings.Contains(out, `"tenant":"tenant-a"`) || !strings.Contains(out, `"key":`) || !strings.Contains(out, `"error":`) {
				t.Fatalf("missing fields: %s", out)
			}
			if strings.Contains(out, "hunter2") || strings.Contains(out, "garbage") {
				t.Fatalf("log leaks secret or body: %s", out)
			}
		})
	}
}

func TestPortalMissingObjectIsNotLoggedAsFailure(t *testing.T) {
	logs := captureLogs(t, slog.LevelDebug)
	h := portal{
		users:        map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}},
		read:         func(context.Context, string, string) ([]byte, error) { return nil, errMissing },
		statusPrefix: "portal/",
	}.handler()
	if rec := get(h, "/", "alice", "pw"); rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	if strings.Contains(logs.String(), "portal read failed") {
		t.Fatal(logs.String())
	}
}

func TestPortalFailedLoginLog(t *testing.T) {
	h := portal{users: map[string]account{"alice": {Tenant: "tenant-a", Password: "hunter2"}}}.handler()
	for _, tc := range []struct {
		name, user, password string
		wantUser, wantKnown  string
		forbidden            []string
	}{
		{"known user wrong password", "alice", "wrongpw", `"user":"alice"`, `"user_known":true`, []string{"wrongpw", "hunter2"}},
		{"unknown user", "mallory", "guess", `"user_known":false`, `"remote_addr":"203.0.113.7:4242"`, []string{"mallory", "guess"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t, slog.LevelInfo)
			if rec := get(h, "/", tc.user, tc.password); rec.Code != http.StatusUnauthorized {
				t.Fatalf("status=%d", rec.Code)
			}
			out := logs.String()
			for _, want := range []string{`"level":"WARN"`, `"msg":"portal login failed"`, `"remote_addr":"203.0.113.7:4242"`, tc.wantUser, tc.wantKnown} {
				if !strings.Contains(out, want) {
					t.Fatalf("missing %s in %s", want, out)
				}
			}
			for _, bad := range tc.forbidden {
				if strings.Contains(out, bad) {
					t.Fatalf("log contains %q: %s", bad, out)
				}
			}
		})
	}
	t.Run("challenge without credentials is not a failure", func(t *testing.T) {
		logs := captureLogs(t, slog.LevelInfo)
		if rec := get(h, "/", "", ""); rec.Code != http.StatusUnauthorized {
			t.Fatalf("status=%d", rec.Code)
		}
		if logs.Len() != 0 {
			t.Fatal(logs.String())
		}
	})
}

func TestInstrumentRecordsRequestDuration(t *testing.T) {
	reader := metric.NewManualReader()
	meter := metric.NewMeterProvider(metric.WithReader(reader)).Meter("test")
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/reports/latest" {
			http.Error(w, "x", http.StatusBadGateway)
		}
	})
	h, err := instrument(meter, next)
	if err != nil {
		t.Fatal(err)
	}
	get(h, "/", "", "")
	get(h, "/reports/latest", "", "")
	get(h, "/tenant-secret-path", "", "")
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "http.server.request.duration" || m.Unit != "s" {
				continue
			}
			hist, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				t.Fatalf("data = %T", m.Data)
			}
			for _, dp := range hist.DataPoints {
				method, _ := dp.Attributes.Value("http.request.method")
				route, _ := dp.Attributes.Value("http.route")
				status, _ := dp.Attributes.Value("http.response.status_code")
				seen[method.AsString()+" "+route.AsString()+" "+status.String()] = true
			}
		}
	}
	for _, want := range []string{"GET / 200", "GET /reports/latest 502", "GET unmatched 200"} {
		if !seen[want] {
			t.Errorf("missing data point %q; have %v", want, seen)
		}
	}
}

func TestAdminServesHTTPMetrics(t *testing.T) {
	meter, shutdown, err := obs.Setup("portal-web", settingsCommon(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = shutdown(context.Background()) }()
	h, err := instrument(meter, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	if err != nil {
		t.Fatal(err)
	}
	get(h, "/healthz", "", "")
	probe := admin.New(0, nil)
	for _, path := range []string{"/livez", "/readyz"} {
		if rec := get(probe, path, "", ""); rec.Code != http.StatusOK {
			t.Fatalf("%s status=%d", path, rec.Code)
		}
	}
	rec := get(probe, "/metrics", "", "")
	body := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(body, "http_server_request_duration_seconds_count") || !strings.Contains(body, `http_route="/healthz"`) {
		t.Fatalf("status=%d body=%s", rec.Code, body)
	}
}

func TestAdminPortDefaultsAndValidation(t *testing.T) {
	t.Setenv("S3_PREFIX", "")
	t.Setenv("SITE_ID", "")
	if err := os.Unsetenv("ADMIN_PORT"); err != nil {
		t.Fatal(err)
	}
	cfg, err := load()
	if err != nil || cfg.common.AdminPort != 9090 || cfg.common.LogLevel != "info" || cfg.common.InstanceID == "" {
		t.Fatalf("defaults = %+v, err=%v", cfg.common, err)
	}
	t.Setenv("ADMIN_PORT", "9191")
	if cfg, err = load(); err != nil || cfg.common.AdminPort != 9191 {
		t.Fatalf("override = %+v, err=%v", cfg.common, err)
	}
	for _, bad := range []string{"0", "70000", "abc", ""} {
		t.Setenv("ADMIN_PORT", bad)
		if _, err := load(); err == nil {
			t.Errorf("ADMIN_PORT=%q accepted", bad)
		}
	}
	t.Setenv("ADMIN_PORT", "9090")
	t.Setenv("LOG_LEVEL", "loud")
	if _, err := load(); err == nil {
		t.Error("invalid LOG_LEVEL accepted")
	}
}

func TestStartupLog(t *testing.T) {
	logs := captureLogs(t, slog.LevelInfo)
	cfg := settings{addr: ":8080", statusPrefix: "portal/"}
	cfg.common.AdminPort = 9090
	cfg.logStartup(true, 2)
	out := logs.String()
	for _, want := range []string{`"level":"INFO"`, `"msg":"portal-web starting"`, `"addr":":8080"`, `"admin_port":9090`, `"accounts":2`, `"reports":true`} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %s in %s", want, out)
		}
	}
}

func settingsCommon(t *testing.T) (c config.Common) {
	t.Helper()
	c.InstanceID, c.SiteID, c.LogLevel = "test", "site", "info"
	return c
}

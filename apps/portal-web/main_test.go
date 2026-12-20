package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestPortalReadsOnlyAuthenticatedTenant(t *testing.T) {
	var keys []string
	server := portal{
		users: map[string]account{"alice": {Tenant: "tenant-a", Password: "secret"}},
		read: func(_ context.Context, _, key string) ([]byte, error) {
			keys = append(keys, key)
			switch key {
			case "portal/tenant-a/latest.json":
				return []byte(`{"tenant_id":"tenant-a","minute":"2026-12-06T12:00:00Z","assets":[{"asset_id":"plant-a","avg_kw":12}]}`), nil
			case "published/tenant-a/latest.json":
				return []byte(`{"tenant_id":"tenant-a","report":{"instruction_id":"b1-report"}}`), nil
			default:
				return nil, fmt.Errorf("unexpected key")
			}
		},
		statusPrefix: "portal/",
		reportPrefix: "published/",
	}.handler()

	for _, tc := range []struct {
		path string
		auth bool
		code int
		body string
	}{
		{"/", false, http.StatusUnauthorized, ""},
		{"/?tenant=tenant-b", true, http.StatusOK, "plant-a"},
		{"/reports/latest?tenant=tenant-b", true, http.StatusOK, "b1-report"},
		{"/tenant-b", true, http.StatusNotFound, ""},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		if tc.auth {
			req.SetBasicAuth("alice", "secret")
		}
		server.ServeHTTP(rec, req)
		if rec.Code != tc.code || !strings.Contains(rec.Body.String(), tc.body) {
			t.Fatalf("%s: status=%d body=%q", tc.path, rec.Code, rec.Body.String())
		}
	}
	if got := strings.Join(keys, ","); got != "portal/tenant-a/latest.json,published/tenant-a/latest.json" {
		t.Fatal(got)
	}
}

func TestPortalRejectsMislabeledDataAndHandlesMissingReport(t *testing.T) {
	for _, tc := range []struct {
		name, statusTenant, reportPrefix, path string
		code                                   int
	}{
		{"mislabeled status", "tenant-b", "", "/", http.StatusBadGateway},
		{"unlabeled status", "", "", "/", http.StatusBadGateway},
		{"report awaiting publication", "tenant-a", "", "/reports/latest", http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := portal{
				users: map[string]account{"alice": {Tenant: "tenant-a", Password: "secret"}},
				read: func(_ context.Context, _, _ string) ([]byte, error) {
					return fmt.Appendf(nil, `{"tenant_id":%q,"assets":[]}`, tc.statusTenant), nil
				},
				statusPrefix: "portal/",
				reportPrefix: tc.reportPrefix,
			}.handler()
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.SetBasicAuth("alice", "secret")
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			if rec.Code != tc.code {
				t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestPortalSettings(t *testing.T) {
	t.Setenv("S3_PREFIX", "/site-b/")
	for _, name := range []string{"PORTAL_PREFIX", "PORTAL_LISTEN_ADDR"} {
		t.Setenv(name, "")
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := load()
	if err != nil || cfg.statusPrefix != "site-b/portal/" || cfg.addr != ":8080" {
		t.Fatalf("defaults = %+v, err=%v", cfg, err)
	}
	t.Setenv("PORTAL_PREFIX", "/custom/")
	t.Setenv("PORTAL_LISTEN_ADDR", "127.0.0.1:9000")
	cfg, err = load()
	if err != nil || cfg.statusPrefix != "site-b/custom/" || cfg.addr != "127.0.0.1:9000" {
		t.Fatalf("overrides = %+v, err=%v", cfg, err)
	}
}

func TestPortalServerDrainsActiveRequest(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, release, shuttingDown := make(chan struct{}), make(chan struct{}), make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusNoContent)
	})}
	server.RegisterOnShutdown(func() { close(shuttingDown) })
	done := make(chan error, 1)
	go func() { done <- serve(ctx, server, listener, 2*time.Second) }()
	result := make(chan int, 1)
	go func() {
		client := &http.Client{Timeout: 3 * time.Second}
		response, err := client.Get("http://" + listener.Addr().String())
		if err != nil {
			result <- 0
			return
		}
		defer func() { _ = response.Body.Close() }()
		result <- response.StatusCode
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("request never entered")
	}
	cancel()
	select {
	case <-shuttingDown:
	case <-time.After(time.Second):
		t.Error("shutdown never started")
	}
	select {
	case err := <-done:
		t.Errorf("server returned before request drained: %v", err)
	default:
	}
	close(release)
	if status := <-result; status != http.StatusNoContent {
		t.Errorf("request status = %d", status)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not return")
	}
}

func TestPublicStatusAllowListAndCard(t *testing.T) {
	upstream := `{"service":{"state":"available"},"data":{"state":"partial","as_of":"2026-12-16T14:04:00Z",` +
		`"affected_window":{"start":"2026-12-16T14:03:00Z","end":"2026-12-16T14:04:00Z"}},` +
		`"last_checked_at":"2026-12-16T14:05:00Z","alertname":"B2Takeover","state":"investigating"}`
	var fail bool
	h := portal{
		users:        map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}},
		read:         func(context.Context, string, string) ([]byte, error) { return nil, errMissing },
		statusPrefix: "portal/",
		publicStatus: func(context.Context) ([]byte, error) {
			if fail {
				return nil, fmt.Errorf("down")
			}
			return []byte(upstream), nil
		},
	}.handler()
	rec := get(h, "/public/status", "", "")
	body := rec.Body.String()
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("status=%d headers=%v", rec.Code, rec.Header())
	}
	for _, leaked := range []string{"alertname", "investigating", "B2Takeover"} {
		if strings.Contains(body, leaked) {
			t.Fatalf("leaked %q: %s", leaked, body)
		}
	}
	for _, want := range []string{`"state":"partial"`, `"affected_window"`, `"last_checked_at":"2026-12-16T14:05:00Z"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q: %s", want, body)
		}
	}
	if page := get(h, "/", "alice", "pw").Body.String(); !strings.Contains(page, `id="service-status"`) {
		t.Fatal("status card missing")
	}
	for _, bad := range []string{`{"service":{"state":"weird"},"data":{"state":"fresh"}}`, `{"service":{"state":"available"},"data":{"state":"fresh"}}`, `nope`} {
		upstream = bad
		if rec := get(h, "/public/status", "", ""); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s: status=%d", bad, rec.Code)
		}
	}
	fail = true
	if rec := get(h, "/public/status", "", ""); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("upstream failure: status=%d", rec.Code)
	}
}

func TestPublicStatusOffWithoutUpstream(t *testing.T) {
	h := portal{
		users:        map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}},
		read:         func(context.Context, string, string) ([]byte, error) { return nil, errMissing },
		statusPrefix: "portal/",
	}.handler()
	if rec := get(h, "/public/status", "", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("status=%d", rec.Code)
	}
	if strings.Contains(get(h, "/", "alice", "pw").Body.String(), "service-status") {
		t.Fatal("card rendered without upstream")
	}
}

func TestPercentScalesBars(t *testing.T) {
	for _, tc := range []struct {
		value, largest float64
		want           string
	}{{50, 100, "50"}, {-120, 120, "100"}, {5, 0, "0"}, {300, 100, "100"}} {
		if got := percent(tc.value, tc.largest); got != tc.want {
			t.Errorf("percent(%v, %v)=%s want %s", tc.value, tc.largest, got, tc.want)
		}
	}
}

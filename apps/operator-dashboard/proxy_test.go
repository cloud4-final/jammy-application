package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestProxyFallsBackOnlyForDefaultOverviewRoutes(t *testing.T) {
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !testSettings().users.accepts(r.Header.Get("Authorization")) {
			t.Error("edge did not receive viewer authorization")
		}
		w.WriteHeader(503)
	}))
	defer edge.Close()
	cfg := testSettings()
	cfg.readURL = edge.URL
	h := newProxyApp(cfg, newUpstreamClient(), func(context.Context) ([]byte, error) {
		return []byte(`{"generated_at":"2026-12-22T11:00:01Z","basis_as_of":"2026-12-22T11:00:00Z","responses":{"/api/overview":{"plant_count":3}}}`), nil
	})
	for target, status := range map[string]int{"/api/overview": 200, "/api/overview?other=x": 503, "/api/plants/solar-1": 503} {
		r := httptest.NewRequest(http.MethodGet, target, nil)
		r.SetBasicAuth("operator", "password")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertStatus(t, w, status)
		if status == 200 && (w.Body.String() != `{"plant_count":3}` ||
			w.Header().Get("X-Jammy-As-Of") != "2026-12-22T11:00:00Z" ||
			w.Header().Get("X-Jammy-Snapshot-As-Of") != "2026-12-22T11:00:01Z") {
			t.Fatalf("fallback body %s headers %v", w.Body.String(), w.Header())
		}
	}
}

func TestProxyUsesSnapshotBasisForRouterSubmission(t *testing.T) {
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer edge.Close()
	var routerCalls atomic.Int64
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		routerCalls.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != submissionPath || r.Header.Get("X-Jammy-Key-Id") != "dashboard" {
			t.Error("unexpected router request")
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"result":"queued","command_id":"draft/one"}`))
	}))
	defer router.Close()
	cfg := testSettings()
	cfg.readURL, cfg.upstream = edge.URL, router.URL
	cfg.publicOrigin = "https://ops.example.test"
	cfg.proxyWrite = true
	h := newProxyApp(cfg, newUpstreamClient(), func(context.Context) ([]byte, error) {
		return []byte(`{"generated_at":"2026-11-30T04:00:00Z","basis_as_of":"2026-11-30T04:00:00Z","responses":{"/api/overview":{}}}`), nil
	}).(*app)
	h.post.now = func() time.Time { return submitNow }
	for _, tc := range []struct {
		origin  string
		enabled bool
		status  int
	}{
		{"https://function.example.test", true, 403},
		{"https://ops.example.test", false, 403},
		{"https://ops.example.test", true, 202},
	} {
		h.cfg.proxyWrite = tc.enabled
		r := httptest.NewRequest(http.MethodPost, "https://function.example.test/api/instructions", strings.NewReader(freshDraft))
		r.Header.Set("Origin", tc.origin)
		r.Header.Set("Content-Type", "application/json")
		r.SetBasicAuth("operator", "password")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertStatus(t, w, tc.status)
	}
	if calls := routerCalls.Load(); calls != 1 {
		t.Fatalf("router calls = %d, want 1", calls)
	}
}

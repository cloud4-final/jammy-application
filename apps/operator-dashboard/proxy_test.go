package main

import (
	"context"
	"net"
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
		return []byte(`{"generated_at":"2026-11-30T04:00:00Z","basis_as_of":"2026-11-30T04:00:00Z","responses":{"/api/overview":{"plant_count":0}}}`), nil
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

func proxySubmit(t *testing.T, edge http.HandlerFunc, snapshotBody, body string) (int, int64) {
	t.Helper()
	read := httptest.NewServer(edge)
	t.Cleanup(read.Close)
	var routerCalls atomic.Int64
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		routerCalls.Add(1)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"result":"queued"}`))
	}))
	t.Cleanup(router.Close)
	cfg := testSettings()
	cfg.readURL, cfg.upstream = read.URL, router.URL
	cfg.publicOrigin = "https://ops.example.test"
	cfg.proxyWrite = true
	h := newProxyApp(cfg, newUpstreamClient(), func(context.Context) ([]byte, error) {
		return []byte(`{"generated_at":"2026-11-30T04:00:00Z","basis_as_of":"2026-11-30T04:00:00Z","responses":{"/api/overview":` + snapshotBody + `}}`), nil
	}).(*app)
	h.post.now = func() time.Time { return submitNow }
	r := httptest.NewRequest(http.MethodPost, "https://function.example.test/api/instructions", strings.NewReader(body))
	r.Header.Set("Origin", cfg.publicOrigin)
	r.Header.Set("Content-Type", "application/json")
	r.SetBasicAuth("operator", "password")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code, routerCalls.Load()
}

func TestProxyRequiresTargetBasisForRoutedSubmission(t *testing.T) {
	routed := strings.Replace(freshDraft, `"valid_until"`, `"routing_keys":["solar-a","solar b&c"],"valid_until"`, 1)
	global := `2026-11-30T04:00:00Z`
	for _, tc := range []struct {
		name, targetBasis string
		edgeStatus, want  int
	}{
		{"targets verified", global, 200, 202},
		{"another asset is newest", "", 200, 422},
		{"targets stale", "2026-11-30T03:44:59Z", 200, 422},
		{"snapshot fallback", "", 503, 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, calls := proxySubmit(t, func(w http.ResponseWriter, r *http.Request) {
				if got := r.URL.Query()["routing_key"]; len(got) != 2 || got[0] != "solar-a" || got[1] != "solar b&c" {
					t.Errorf("targets not sent to the edge: %q", r.URL.RawQuery)
				}
				w.Header().Set("X-Jammy-As-Of", global)
				if tc.targetBasis != "" {
					w.Header().Set("X-Jammy-Target-As-Of", tc.targetBasis)
				}
				w.WriteHeader(tc.edgeStatus)
			}, `{"plant_count":3}`, routed)
			if status != tc.want || (calls == 1) != (tc.want == 202) {
				t.Fatalf("status %d, router calls %d", status, calls)
			}
		})
	}
}

func TestProxyIncompleteSnapshotOverviewNeverReachesRouter(t *testing.T) {
	for _, overview := range []string{"null", "{}", "[]"} {
		status, calls := proxySubmit(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}, overview, freshDraft)
		if status != 422 || calls != 0 {
			t.Fatalf("overview %s: status %d, router calls %d", overview, status, calls)
		}
	}
}

func TestProxyDoesNotRetry5xxOnAnotherPeer(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first func(http.ResponseWriter)
		calls int64
	}{
		{"5xx", func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) }, 1},
		{"connection failure", func(http.ResponseWriter) { panic(http.ErrAbortHandler) }, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) == 1 {
					tc.first(w)
					return
				}
				_, _ = w.Write([]byte(`{}`))
			}))
			defer edge.Close()
			transport := &http.Transport{DisableKeepAlives: true}
			transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, edge.Listener.Addr().String())
			}
			p := &readProxy{origin: "http://localhost", client: &http.Client{Transport: transport},
				peers: func(context.Context, string) ([]string, error) { return []string{"10.0.0.1", "10.0.0.2"}, nil }}
			_, err := p.fetch(httptest.NewRequest(http.MethodGet, "/api/overview", nil), "/api/overview")
			if (err == nil) != (tc.calls == 2) || calls.Load() != tc.calls {
				t.Fatalf("edge calls = %d, error %v", calls.Load(), err)
			}
		})
	}
}

package admin

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestReadyzTracksDependency(t *testing.T) {
	ready := false
	server := New(9090, map[string]func(context.Context) bool{
		"db": func(context.Context) bool { return ready },
		"s3": func(context.Context) bool { return true },
	})
	checkReady(t, server, 503, `{"status":"fail","checks":{"db":"fail","s3":"ok"}}`)
	ready = true
	checkReady(t, server, 200, `{"status":"ok","checks":{"db":"ok","s3":"ok"}}`)
	server.SetDraining()
	checkReady(t, server, 503, `{"status":"fail","checks":{}}`)
}

func TestReadyzTimesOut(t *testing.T) {
	server := New(9090, map[string]func(context.Context) bool{
		"slow": func(ctx context.Context) bool {
			select {
			case <-ctx.Done():
			case <-time.After(3 * time.Second):
			}
			return true
		},
		"fast": func(context.Context) bool { return true },
	})
	start := time.Now()
	checkReady(t, server, 503, `{"status":"fail","checks":{"fast":"ok","slow":"fail"}}`)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("readiness took %v", elapsed)
	}
}

func TestReadyzSurvivesPanickingCheck(t *testing.T) {
	server := New(9090, map[string]func(context.Context) bool{
		"boom": func(context.Context) bool { panic("check failed") },
		"fast": func(context.Context) bool { return true },
	})
	start := time.Now()
	checkReady(t, server, 503, `{"status":"fail","checks":{"boom":"fail","fast":"ok"}}`)
	if elapsed := time.Since(start); elapsed >= 1500*time.Millisecond {
		t.Fatalf("readiness took %v", elapsed)
	}
}

func checkReady(t *testing.T, server http.Handler, code int, body string) {
	t.Helper()
	response := httptest.NewRecorder()
	server.ServeHTTP(response, httptest.NewRequest("GET", "/readyz", nil))
	if response.Code != code || response.Header().Get("Content-Type") != "application/json" ||
		response.Body.String() != body+"\n" {
		t.Fatalf("readyz = %d %q %s", response.Code, response.Header().Get("Content-Type"), response.Body)
	}
}

func TestLivezAlways200(t *testing.T) {
	server := New(9090, map[string]func(context.Context) bool{"db": func(context.Context) bool { return false }})
	checkStatus(t, server, "/livez", 200)
	server.SetDraining()
	checkStatus(t, server, "/livez", 200)
}

func checkStatus(t *testing.T, server http.Handler, path string, want int) {
	t.Helper()
	response := httptest.NewRecorder()
	server.ServeHTTP(response, httptest.NewRequest("GET", path, nil))
	if response.Code != want {
		t.Fatalf("%s status = %d, want %d", path, response.Code, want)
	}
}

func TestPprofDisabledByDefault(t *testing.T) {
	t.Setenv("ADMIN_PPROF", "")
	server := New(9090, nil)
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/profile", "/debug/pprof/cmdline", "/debug/pprof/symbol"} {
		response := httptest.NewRecorder()
		server.ServeHTTP(response, httptest.NewRequest("GET", path, nil))
		if response.Code != http.StatusNotFound {
			t.Errorf("%s status = %d, want 404", path, response.Code)
		}
	}
}

func TestPprofEnabledByEnv(t *testing.T) {
	t.Setenv("ADMIN_PPROF", "true")
	server := New(9090, nil)
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap?debug=1", "/debug/pprof/goroutine?debug=1", "/debug/pprof/profile?seconds=1", "/debug/pprof/cmdline"} {
		response := httptest.NewRecorder()
		server.ServeHTTP(response, httptest.NewRequest("GET", path, nil))
		if response.Code != http.StatusOK {
			t.Errorf("%s status = %d, want 200", path, response.Code)
		}
	}
}

func TestPprofSymbolAcceptsPost(t *testing.T) {
	t.Setenv("ADMIN_PPROF", "true")
	server := New(9090, nil)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, httptest.NewRequest("POST", "/debug/pprof/symbol", strings.NewReader("0x1")))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", response.Code)
	}
}

func TestPprofProfileOutlivesWriteTimeout(t *testing.T) {
	t.Setenv("ADMIN_PPROF", "true")
	server := New(9090, nil)
	ts := httptest.NewUnstartedServer(server)
	ts.Config.WriteTimeout = time.Second
	ts.Start()
	t.Cleanup(ts.Close)
	response, err := http.Get(ts.URL + "/debug/pprof/profile?seconds=2")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", response.StatusCode)
	}
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/admin"
)

func testSettings() settings {
	return settings{users: credentials{"operator": "password"}, secret: []byte("dashboard-test-secret"),
		upstream: "http://upstream", stateMaxAge: 60, graceSeconds: 120}
}

func writeSetting(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func setDashboardEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DASHBOARD_USERS_FILE", writeSetting(t, `{"operator":"password"}`))
	t.Setenv("DASHBOARD_USERS_FILE_FILE", "")
	t.Setenv("DASHBOARD_HMAC_SECRET", "env-key")
	t.Setenv("DASHBOARD_HMAC_SECRET_FILE", "")
	t.Setenv("INSTRUCTION_API_URL", "http://instruction-api:8080")
	t.Setenv("ALLOCATION_STATE_MAX_AGE", "120s")
	t.Setenv("COMPLIANCE_GRACE_SECONDS", "120")
}

func TestRequiredDashboardSettings(t *testing.T) {
	for _, name := range []string{"DASHBOARD_USERS_FILE", "DASHBOARD_HMAC_SECRET", "INSTRUCTION_API_URL"} {
		t.Run(name, func(t *testing.T) {
			setDashboardEnv(t)
			t.Setenv(name, "")
			if _, err := loadSettings(); err == nil || err.Error() != name+" is required" {
				t.Fatalf("expected required setting error, got %v", err)
			}
		})
	}
}

func TestAllocationStateMaxAgeDefaultMatchesDispatcher(t *testing.T) {
	setDashboardEnv(t)
	t.Setenv("ALLOCATION_STATE_MAX_AGE_FILE", "")
	if err := os.Unsetenv("ALLOCATION_STATE_MAX_AGE"); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadSettings()
	if err != nil {
		t.Fatal(err)
	}
	checkEqual(t, cfg.stateMaxAge, int64(900))
}

func TestSecretFileTakesPrecedence(t *testing.T) {
	setDashboardEnv(t)
	t.Setenv("DASHBOARD_HMAC_SECRET_FILE", writeSetting(t, "file-key\n"))
	t.Setenv("ALLOCATION_STATE_MAX_AGE", "45s")
	cfg, err := loadSettings()
	if err != nil || string(cfg.secret) != "file-key" || cfg.stateMaxAge != 45 || cfg.graceSeconds != 120 {
		t.Fatalf("settings did not preserve the secret file and duration: %v", err)
	}
}

func TestInvalidUserFiles(t *testing.T) {
	for _, data := range []string{`{}`, `[1]`, "invalid JSON", `{"name":""}`, `{"a:b":"p"}`,
		`{"":"p"}`, `{"user":123}`, `{"user":null}`, `{"\ud800":"p"}`} {
		t.Run(data, func(t *testing.T) {
			if _, err := loadUsers(writeSetting(t, data)); err == nil || !strings.Contains(err.Error(), "DASHBOARD_USERS_FILE") {
				t.Fatalf("expected credentials error, got %v", err)
			}
		})
	}
}

func request(h http.Handler, method, path string, body *strings.Reader, user, password string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, body)
	if user != "" {
		r.SetBasicAuth(user, password)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func get(h http.Handler, path string) *httptest.ResponseRecorder {
	return request(h, http.MethodGet, path, strings.NewReader(""), "operator", "password")
}

func assertStatus(t *testing.T, w *httptest.ResponseRecorder, status int) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("got %d, want %d: %s", w.Code, status, w.Body)
	}
}

func decodeResponse[T any](t *testing.T, w *httptest.ResponseRecorder, status int) T {
	t.Helper()
	assertStatus(t, w, status)
	var data T
	if err := json.Unmarshal(w.Body.Bytes(), &data); err != nil {
		t.Fatalf("invalid JSON %s: %v", w.Body, err)
	}
	return data
}

func TestPublicRoutesRequireBasicAuth(t *testing.T) {
	h := newApp(nil, testSettings(), nil)
	for _, path := range []string{"/", "/static/app.js", "/api/overview"} {
		for _, auth := range [][2]string{{"", ""}, {"unknown", "password"}, {"operator", "wrong"}} {
			w := request(h, http.MethodGet, path, strings.NewReader(""), auth[0], auth[1])
			data := decodeResponse[map[string]any](t, w, 401)
			secure := w.Header().Get("Content-Security-Policy") == "default-src 'self'; frame-ancestors 'none'" &&
				w.Header().Get("X-Content-Type-Options") == "nosniff"
			if !secure || w.Header().Get("WWW-Authenticate") != `Basic realm="jammy-dashboard"` ||
				data["detail"] != "Valid Basic authentication is required" ||
				(strings.HasPrefix(path, "/api/") && w.Header().Get("Cache-Control") != "no-store") {
				t.Fatalf("%s: headers %v, body %v", path, w.Header(), data)
			}
		}
	}
}

func TestErrorsAreProblemJSONWithLegacyDetail(t *testing.T) {
	h := newApp(nil, testSettings(), nil)
	unauthorized := request(h, http.MethodGet, "/api/overview", strings.NewReader(""), "", "")
	notFound := get(h, "/nope")
	notAllowed := request(h, http.MethodPost, "/api/overview", strings.NewReader(""), "operator", "password")
	unavailable := httptest.NewRecorder()
	queryResponse(unavailable, "/api/overview", nil, errors.New("connection refused"))
	internal := httptest.NewRecorder()
	queryResponse(internal, "/api/plants/", nil, errStoredInstruction)
	for _, tc := range []struct {
		w            *httptest.ResponseRecorder
		status       int
		code, phrase string
	}{
		{unauthorized, 401, "unauthorized", "Valid Basic authentication is required"},
		{notFound, 404, "not_found", "Not Found"},
		{notAllowed, 405, "method_not_allowed", "Method Not Allowed"},
		{unavailable, 503, "database_unavailable", "Database unavailable"},
		{internal, 500, "internal_error", "Internal Server Error"},
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			if got := tc.w.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Fatalf("content type %q", got)
			}
			body := decodeResponse[map[string]any](t, tc.w, tc.status)
			want := map[string]any{
				"type": "https://jammy.dev/problems/" + tc.code, "title": tc.phrase,
				"status": float64(tc.status), "detail": tc.phrase,
			}
			if len(body) != len(want) {
				t.Fatalf("got %v, want %v", body, want)
			}
			for k, v := range want {
				if body[k] != v {
					t.Fatalf("%s: got %v, want %v", k, body[k], v)
				}
			}
		})
	}
}

func TestInvalidQueryIsProblemJSONWithLegacyDetail(t *testing.T) {
	w := get(newApp(nil, testSettings(), nil), "/api/instructions?limit=x")
	if got := w.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("content type %q", got)
	}
	body := decodeResponse[map[string]any](t, w, 422)
	issues, _ := body["detail"].([]any)
	if len(body) != 4 || len(issues) != 1 || body["title"] != "Request validation failed" ||
		body["type"] != "https://jammy.dev/problems/validation_error" || body["status"] != float64(422) {
		t.Fatalf("got %v", body)
	}
	issue, _ := issues[0].(map[string]any)
	if issue["type"] != "int_parsing" || issue["input"] != "x" {
		t.Fatalf("legacy detail changed: %v", issue)
	}
}

func TestIndexHeaders(t *testing.T) {
	w := get(newApp(nil, testSettings(), nil), "/")
	assertStatus(t, w, 200)
	if !strings.HasPrefix(w.Header().Get("Content-Type"), "text/html") ||
		w.Header().Get("Content-Security-Policy") != "default-src 'self'; frame-ancestors 'none'" ||
		w.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("unexpected headers %v", w.Header())
	}
}

func TestStaticIsEmbeddedAndSelfContained(t *testing.T) {
	h := newApp(nil, testSettings(), nil)
	for path, contentType := range map[string]string{"/static/app.js": "javascript", "/static/app.css": "text/css"} {
		w := get(h, path)
		assertStatus(t, w, 200)
		if !strings.Contains(w.Header().Get("Content-Type"), contentType) || w.Body.Len() == 0 {
			t.Fatalf("%s has type %s or missing contents", path, w.Header().Get("Content-Type"))
		}
		for _, forbidden := range []string{"http://", "https://", "innerHTML"} {
			if strings.Contains(w.Body.String(), forbidden) {
				t.Fatalf("%s includes %q", path, forbidden)
			}
		}
	}
}

func TestAdminEndpointsSeparateFromPublic(t *testing.T) {
	public, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = public.Close() }()
	adminPort := freePort(t)
	probe := adminProbe(adminPort, func(context.Context) bool { return true })
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	if err := probe.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = probe.Shutdown(context.Background()) })
	finished := make(chan error, 1)
	go func() { finished <- serve(ctx, public, newApp(nil, testSettings(), nil), probe, time.Second) }()
	client := newUpstreamClient()
	defer client.CloseIdleConnections()
	for _, path := range []string{"/livez", "/readyz", "/metrics"} {
		for _, target := range []struct {
			addr string
			want int
		}{{public.Addr().String(), 404}, {net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort)), 200}} {
			r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+target.addr+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			r.SetBasicAuth("operator", "password")
			resp, err := client.Do(r)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != target.want {
				t.Fatalf("%s%s returned %d, want %d", target.addr, path, resp.StatusCode, target.want)
			}
			if path == "/livez" && target.want == 200 && (string(body) != "ok" || resp.Header.Get("Content-Type") != "") {
				t.Fatalf("unexpected liveness response: %v %q", resp.Header, body)
			}
			if path == "/metrics" && target.want == 200 && !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") {
				t.Fatalf("unexpected metrics type: %v", resp.Header)
			}
		}
	}
	stop()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}

func TestStalledBodyIsRejectedAndClosed(t *testing.T) {
	public, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	finished := make(chan error, 1)
	probe := adminProbe(0, func(context.Context) bool { return true })
	go func() { finished <- serve(ctx, public, newApp(nil, testSettings(), nil), probe, time.Second) }()
	defer func() {
		stop()
		if err := <-finished; err != nil {
			t.Error(err)
		}
	}()
	conn, err := net.Dial("tcp", public.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "POST /api/instructions HTTP/1.1\r\nHost: dashboard\r\nContent-Length: 100\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	// ReadAll returns without error only if the server closes the connection.
	response, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("connection stayed open: %v", err)
	}
	if !strings.HasPrefix(string(response), "HTTP/1.1 401 ") {
		t.Fatalf("unexpected response: %q", response)
	}
}

func TestAdminRoutingCompatibility(t *testing.T) {
	probe := adminProbe(0, func(context.Context) bool { return true })
	getProbe := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		probe.ServeHTTP(w, httptest.NewRequest(method, "http://dashboard"+path, nil))
		return w
	}
	w := getProbe(http.MethodGet, "/readyz/")
	assertStatus(t, w, 307)
	if w.Header().Get("Location") != "http://dashboard/readyz" {
		t.Fatalf("unexpected redirect: %v", w.Header())
	}
	w = getProbe(http.MethodHead, "/livez")
	assertStatus(t, w, 405)
	if w.Header().Get("Allow") != "GET" {
		t.Fatalf("unexpected method header: %v", w.Header())
	}
	probe.SetDraining()
	w = getProbe(http.MethodGet, "/readyz")
	data := decodeResponse[map[string]any](t, w, 503)
	if data["status"] != "fail" || len(data["checks"].(map[string]any)) != 0 {
		t.Fatalf("unexpected draining response: %v", data)
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
}

func assertReadiness(t *testing.T, probe *admin.Server, status int, want string) {
	t.Helper()
	w := httptest.NewRecorder()
	probe.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	data := decodeResponse[map[string]any](t, w, status)
	if data["checks"].(map[string]any)["postgres"] != want {
		t.Fatalf("unexpected readiness %v", data)
	}
}

package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestSignInAndProxy(t *testing.T) {
	const host = "localhost:18081"
	const origin = "http://" + host
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		user, password, _ := r.BasicAuth()
		if user != "operator" || password != "test-password" {
			w.Header().Set("WWW-Authenticate", "Basic")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Cookie") != "" {
			t.Error("browser cookies reached upstream")
		}
		if r.URL.Path == "/api/overview" && (r.Host != host || r.Header.Get("Origin") != origin) {
			t.Error("proxy changed the browser origin")
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	app := newLogin("Dashboard", "dashboard_session", target)
	portal := newLogin("Portal", "portal_session", target)
	send := func(handler http.Handler, method, path, host, origin, user, pass string, cookie *http.Cookie) *httptest.ResponseRecorder {
		form := url.Values{"username": {user}, "password": {pass}}
		request := httptest.NewRequest(method, path, strings.NewReader(form.Encode()))
		request.Host = host
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if origin != "" {
			request.Header.Set("Origin", origin)
		}
		if cookie != nil {
			request.AddCookie(cookie)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	check := func(response *httptest.ResponseRecorder, want int) {
		t.Helper()
		if response.Code != want {
			t.Fatalf("status = %d, want %d", response.Code, want)
		}
	}
	form := send(app, "GET", "/", host, "", "", "", nil)
	check(form, 200)
	if !strings.Contains(form.Body.String(), `type="password"`) || !strings.Contains(form.Body.String(), `method="post"`) {
		t.Fatal("home page lacks sign-in controls")
	}
	check(send(app, "GET", "/", "example.test", "", "", "", nil), 400)
	check(send(app, "GET", "/api/overview", host, "", "", "", nil), 401)
	check(send(app, "POST", loginPath, host, "", "operator", "test-password", nil), 403)
	if calls != 0 {
		t.Fatalf("anonymous traffic reached upstream %d times", calls)
	}
	bad := send(app, "POST", loginPath, host, origin, "tenant-test", "test-password", nil)
	check(bad, 401)
	if bad.Header().Get("WWW-Authenticate") != "" || bad.Header().Get("Set-Cookie") != "" {
		t.Fatal("failed sign-in challenged the browser or created a session")
	}
	ok := send(app, "POST", loginPath, host, origin, "operator", "test-password", nil)
	check(ok, 303)
	if ok.Header().Get("Location") != "/" {
		t.Fatal("successful sign-in did not redirect home")
	}
	cookies := ok.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != "dashboard_session" || !cookies[0].HttpOnly ||
		cookies[0].SameSite != http.SameSiteStrictMode || cookies[0].MaxAge != int(sessionTTL/time.Second) ||
		strings.Contains(cookies[0].Value, "test-password") {
		t.Fatal("invalid session cookie")
	}
	cookie := cookies[0]
	check(send(app, "GET", "/", host, "", "", "", cookie), 200)
	check(send(app, "GET", "/api/overview", host, origin, "", "", cookie), 200)
	check(send(portal, "GET", "/api/overview", host, origin, "", "", cookie), 401)
	check(send(app, "POST", "/api/overview", host, "http://localhost:18082", "", "", cookie), 403)
	check(send(app, "POST", "/api/overview", host, origin, "", "", cookie), 200)
	app.mu.Lock()
	saved := app.sessions[cookie.Value]
	saved.expires = time.Now().Add(-time.Second)
	app.sessions[cookie.Value] = saved
	app.mu.Unlock()
	check(send(app, "GET", "/api/overview", host, origin, "", "", cookie), 401)
}

func TestUpstreamRedirectIsNotAValidLogin(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/public", http.StatusFound)
			return
		}
		_, _ = io.WriteString(w, "public")
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	app := newLogin("Portal", "portal_session", target)
	req := httptest.NewRequest("POST", loginPath, strings.NewReader("username=test&password=test"))
	req.Host = "127.0.0.1:18082"
	req.Header.Set("Origin", "http://127.0.0.1:18082")
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	got := httptest.NewRecorder()
	app.ServeHTTP(got, req)
	if got.Code == 303 || got.Header().Get("Set-Cookie") != "" {
		t.Fatal("an upstream redirect created a session")
	}
}

func TestListenAddresses(t *testing.T) {
	vars := map[string]string{}
	getenv := func(name string) string { return vars[name] }
	base, err := parseArgs(nil, getenv)
	if err != nil || base.dashboardAddr != "127.0.0.1:18081" || base.portalAddr != "127.0.0.1:18082" {
		t.Fatalf("defaults=%+v, err=%v", base, err)
	}
	vars["SSH_LOGIN_DASHBOARD_ADDR"] = "127.0.0.1:19081"
	vars["SSH_LOGIN_PORTAL_ADDR"] = "127.0.0.1:19082"
	cfg, err := parseArgs([]string{"-portal-addr", "127.0.0.2:20082"}, getenv)
	if err != nil || cfg.dashboardAddr != "127.0.0.1:19081" || cfg.portalAddr != "127.0.0.2:20082" {
		t.Fatalf("overrides=%+v, err=%v", cfg, err)
	}
}

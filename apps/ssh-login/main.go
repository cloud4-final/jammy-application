package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"html/template"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	loginPath   = "/__ssh_login"
	sessionTTL  = 30 * time.Minute
	maxSessions = 256
)

var loginPage = template.Must(template.New("login").Parse(`<!doctype html>
<html lang="ko">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{.Title}} 로그인</title>
<style>
body{margin:0;background:#f2f5f2;color:#20302a;font:1rem system-ui,sans-serif}
main{margin:12vh auto 2rem;box-sizing:border-box;max-width:26rem;width:calc(100% - 2rem);padding:2rem;background:#fff;border:1px solid #ccd8d0;border-radius:12px}
h1{margin:0 0 1.5rem;font-size:1.5rem}
label{display:block;margin-top:1rem}
input,button{box-sizing:border-box;width:100%;font:inherit;padding:.7rem;border:1px solid #72867a;border-radius:6px}
input{margin-top:.35rem}button{margin-top:1.25rem;color:#fff;background:#184d39;border-color:#184d39;cursor:pointer}
[role=alert]{color:#9b241a}
</style></head>
<body><main><h1>{{.Title}} 로그인</h1>
{{if .Error}}<p role="alert">{{.Error}}</p>{{end}}
<form action="/__ssh_login" method="post">
<label>사용자 이름<input name="username" autocomplete="username" maxlength="256" required></label>
<label>비밀번호<input name="password" type="password" autocomplete="current-password" required></label>
<button type="submit">로그인</button>
</form></main></body></html>`))

type session struct {
	user, password string
	expires        time.Time
}

type login struct {
	title, cookie string
	target        *url.URL
	verify        *http.Client
	proxy         *httputil.ReverseProxy
	mu            sync.Mutex
	sessions      map[string]session
}

func newLogin(title, cookie string, target *url.URL) *login {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.ResponseHeaderTimeout = 10 * time.Second
	app := &login{
		title: title, cookie: cookie, target: target, sessions: make(map[string]session),
		verify: &http.Client{
			Transport:     transport,
			Timeout:       6 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	app.proxy = &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.Out.Host = r.In.Host
			r.Out.Header.Del("Cookie")
		},
		ModifyResponse: func(r *http.Response) error {
			r.Header.Del("Set-Cookie")
			r.Header.Del("WWW-Authenticate")
			r.Header.Set("Cache-Control", "private, no-store")
			if r.StatusCode == http.StatusUnauthorized && r.Request.Method == http.MethodGet && r.Request.URL.Path == "/" {
				_ = r.Body.Close()
				r.Body = http.NoBody
				r.ContentLength = 0
				r.Header.Set("Content-Length", "0")
				r.Header.Set("Location", loginPath)
				r.StatusCode = http.StatusSeeOther
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "Upstream unavailable", http.StatusBadGateway)
		},
	}
	return app
}

func validHost(value string) bool {
	host, port, err := net.SplitHostPort(value)
	if err != nil {
		host = value
	} else if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 || strconv.Itoa(n) != port {
		return false
	}
	return host == "localhost" || host == "127.0.0.1"
}

func (a *login) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if !validHost(r.Host) || r.URL.IsAbs() {
		http.Error(w, "Invalid Host", http.StatusBadRequest)
		return
	}
	safe := r.Method == http.MethodGet || r.Method == http.MethodHead
	if !safe {
		origins := r.Header.Values("Origin")
		if len(origins) != 1 || origins[0] != "http://"+r.Host {
			http.Error(w, "A matching Origin is required", http.StatusForbidden)
			return
		}
	}
	if r.URL.Path == loginPath {
		switch r.Method {
		case http.MethodGet, http.MethodHead:
			a.form(w, http.StatusOK, "")
		case http.MethodPost:
			a.signIn(w, r)
		default:
			w.Header().Set("Allow", "GET, HEAD, POST")
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
		return
	}

	cookie, _ := r.Cookie(a.cookie)
	account, ok := a.lookup(cookie)
	if !ok {
		if safe && r.URL.Path == "/" {
			a.form(w, http.StatusOK, "")
		} else {
			http.Error(w, "Sign in at /", http.StatusUnauthorized)
		}
		return
	}
	r.SetBasicAuth(account.user, account.password)
	a.proxy.ServeHTTP(w, r)
}

func (a *login) form(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
	w.WriteHeader(status)
	_ = loginPage.Execute(w, struct{ Title, Error string }{a.title, message})
}

func (a *login) signIn(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	if err := r.ParseForm(); err != nil || len(r.PostForm["username"]) != 1 || len(r.PostForm["password"]) != 1 {
		a.form(w, http.StatusBadRequest, "사용자 이름과 비밀번호를 입력하세요.")
		return
	}
	user, password := r.PostForm.Get("username"), r.PostForm.Get("password")
	if user == "" || password == "" || strings.Contains(user, ":") {
		a.form(w, http.StatusBadRequest, "사용자 이름과 비밀번호를 확인하세요.")
		return
	}
	check, err := http.NewRequestWithContext(r.Context(), http.MethodGet, a.target.String()+"/", nil)
	if err != nil {
		a.form(w, http.StatusBadGateway, "서비스에 연결할 수 없습니다.")
		return
	}
	check.Host = r.Host
	check.SetBasicAuth(user, password)
	result, err := a.verify.Do(check)
	if err != nil {
		a.form(w, http.StatusBadGateway, "서비스에 연결할 수 없습니다.")
		return
	}
	_ = result.Body.Close()
	switch result.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		a.form(w, http.StatusUnauthorized, "사용자 이름 또는 비밀번호가 올바르지 않습니다.")
		return
	default:
		a.form(w, http.StatusBadGateway, "서비스에 연결할 수 없습니다.")
		return
	}
	previous, _ := r.Cookie(a.cookie)
	token := a.issue(user, password, previous)
	http.SetCookie(w, &http.Cookie{
		Name: a.cookie, Value: token, Path: "/", HttpOnly: true,
		SameSite: http.SameSiteStrictMode, MaxAge: int(sessionTTL / time.Second),
	})
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (a *login) lookup(cookie *http.Cookie) (session, bool) {
	if cookie == nil {
		return session{}, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	account, ok := a.sessions[cookie.Value]
	if !ok {
		return session{}, false
	}
	if !time.Now().Before(account.expires) {
		delete(a.sessions, cookie.Value)
		return session{}, false
	}
	return account, true
}

func (a *login) issue(user, password string, previous *http.Cookie) string {
	now := time.Now()
	token := rand.Text()
	a.mu.Lock()
	defer a.mu.Unlock()
	if previous != nil {
		delete(a.sessions, previous.Value)
	}
	for key, account := range a.sessions {
		if !now.Before(account.expires) {
			delete(a.sessions, key)
		}
	}
	if len(a.sessions) >= maxSessions {
		var oldestKey string
		var oldest time.Time
		for key, account := range a.sessions {
			if oldest.IsZero() || account.expires.Before(oldest) {
				oldestKey, oldest = key, account.expires
			}
		}
		delete(a.sessions, oldestKey)
	}
	a.sessions[token] = session{user, password, now.Add(sessionTTL)}
	return token
}

func run(cfg settings) error {
	type profile struct{ addr, title, cookie, upstream string }
	profiles := []profile{
		{cfg.dashboardAddr, "JAMMY 운영자 대시보드", "jammy_dashboard_session", cfg.dashboard},
		{cfg.portalAddr, "JAMMY 사업자 포털", "jammy_portal_session", cfg.portal},
	}
	var servers []*http.Server
	var listeners []net.Listener
	defer func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
	}()
	for _, p := range profiles {
		target, err := url.Parse(p.upstream)
		if err != nil || target.Scheme != "http" || target.Host == "" || target.User != nil ||
			target.Path != "" || target.RawQuery != "" || target.ForceQuery || target.Fragment != "" {
			return errors.New("upstream must be an HTTP origin")
		}
		listener, err := net.Listen("tcp4", p.addr)
		if err != nil {
			return err
		}
		listeners = append(listeners, listener)
		servers = append(servers, &http.Server{
			Handler:           newLogin(p.title, p.cookie, target),
			ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
			WriteTimeout: 20 * time.Second, IdleTimeout: 45 * time.Second,
		})
	}
	stopped := make(chan error, len(servers))
	for i, server := range servers {
		go func() { stopped <- server.Serve(listeners[i]) }()
	}
	err := <-stopped
	for _, server := range servers {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = server.Shutdown(ctx)
		cancel()
	}
	return err
}

type settings struct {
	dashboard, portal         string
	dashboardAddr, portalAddr string
}

func parseArgs(args []string, getenv func(string) string) (settings, error) {
	var cfg settings
	dashboardAddr := getenv("SSH_LOGIN_DASHBOARD_ADDR")
	if dashboardAddr == "" {
		dashboardAddr = "127.0.0.1:18081"
	}
	portalAddr := getenv("SSH_LOGIN_PORTAL_ADDR")
	if portalAddr == "" {
		portalAddr = "127.0.0.1:18082"
	}
	flags := flag.NewFlagSet("ssh-login", flag.ContinueOnError)
	flags.StringVar(&cfg.dashboard, "dashboard", "", "Dashboard upstream HTTP origin")
	flags.StringVar(&cfg.portal, "portal", "", "Portal upstream HTTP origin")
	flags.StringVar(&cfg.dashboardAddr, "dashboard-addr", dashboardAddr, "Dashboard listen address")
	flags.StringVar(&cfg.portalAddr, "portal-addr", portalAddr, "Portal listen address")
	return cfg, flags.Parse(args)
}

func main() {
	cfg, err := parseArgs(os.Args[1:], os.Getenv)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		os.Exit(2)
	}
	if err := run(cfg); err != nil {
		log.Fatal(err)
	}
}

package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/cloud4-final/jammy-application/libs/go/s3x"
)

const service = "portal-web"

var errMissing = errors.New("object missing")

type account struct {
	Tenant   string `json:"tenant_id"`
	Password string `json:"password"`
}

type statusView struct {
	Tenant string `json:"tenant_id"`
	Minute string `json:"minute"`
	Assets []struct {
		ID    string  `json:"asset_id"`
		Count int64   `json:"count"`
		Avg   float64 `json:"avg_kw"`
		Min   float64 `json:"min_kw"`
		Max   float64 `json:"max_kw"`
	} `json:"assets"`
	Reports bool `json:"-"`
}

type portal struct {
	users        map[string]account
	read         func(context.Context, string, string) ([]byte, error)
	statusBucket string
	reportBucket string
	statusPrefix string
	reportPrefix string
}

var page = template.Must(template.New("portal").Parse(`<!doctype html>
<html lang="ko"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>JAMMY 사업자 포털</title>
<style>body{margin:2rem auto;padding:0 1rem;max-width:62rem;font:16px system-ui;color:#15231d;background:#fafbf9}
header{border-bottom:1px solid #c7d4ca}h1{margin-bottom:.4rem}section{margin-top:2rem}
table{width:100%;border-collapse:collapse;background:white}th,td{padding:.65rem;text-align:left;border-bottom:1px solid #dce3dd}
a{color:#185c3b} small{color:#40534a}</style>
<header><h1>JAMMY 사업자 포털</h1><p>{{.Tenant}}</p></header>
<main><section><h2>발전소 상태</h2>{{if .Minute}}<p>집계 시각 {{.Minute}}</p>{{end}}
{{if .Assets}}<table><thead><tr><th>발전소</th><th>평균 kW</th><th>최소 kW</th><th>최대 kW</th><th>계량 건수</th></tr></thead>
<tbody>{{range .Assets}}<tr><td>{{.ID}}</td><td>{{printf "%.2f" .Avg}}</td><td>{{printf "%.2f" .Min}}</td><td>{{printf "%.2f" .Max}}</td><td>{{.Count}}</td></tr>{{end}}</tbody></table>
{{else}}<p>표시할 계량이 없습니다.</p>{{end}}</section>
<section><h2>B1 확정 리포트</h2>{{if .Reports}}<p><a href="/reports/latest">최근 확정 리포트 열기</a></p>{{else}}<p>B1 확정 리포트 연동 대기 중입니다.</p>{{end}}</section></main>
</html>`))

func (p portal) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /{$}", p.auth(p.status))
	mux.HandleFunc("GET /reports/latest", p.auth(p.report))
	return mux
}

func (p portal) auth(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		user, password, sent := r.BasicAuth()
		acct, exists := p.users[user]
		expected := sha256.Sum256([]byte(acct.Password))
		actual := sha256.Sum256([]byte(password))
		valid := subtle.ConstantTimeCompare(expected[:], actual[:])
		if !sent || !exists || valid != 1 {
			if sent {
				// Unknown user names and passwords are never logged.
				attrs := []any{"remote_addr", r.RemoteAddr, "user_known", exists}
				if exists {
					attrs = append(attrs, "user", user)
				}
				slog.Warn("portal login failed", attrs...)
			}
			w.Header().Set("WWW-Authenticate", `Basic realm="jammy-portal", charset="UTF-8"`)
			http.Error(w, "로그인이 필요합니다.", http.StatusUnauthorized)
			return
		}
		next(w, r, acct.Tenant)
	}
}

func (p portal) status(w http.ResponseWriter, r *http.Request, tenant string) {
	key := p.statusPrefix + tenant + "/latest.json"
	if minute := r.URL.Query().Get("minute"); minute != "" {
		if _, err := time.Parse("200601021504", minute); err != nil {
			http.Error(w, "집계 시각 형식이 올바르지 않습니다.", http.StatusBadRequest)
			return
		}
		key = p.statusPrefix + tenant + "/1m/" + minute + ".json"
	}
	var view statusView
	data, err := p.read(r.Context(), p.statusBucket, key)
	switch {
	case errors.Is(err, errMissing):
		view.Tenant = tenant
	case err != nil || json.Unmarshal(data, &view) != nil || view.Tenant != tenant:
		warnReadFailed(tenant, key, err)
		http.Error(w, "계량 정보를 조회할 수 없습니다.", http.StatusBadGateway)
		return
	}
	view.Reports = p.reportPrefix != ""
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := page.Execute(w, view); err != nil {
		slog.Error("portal template failed", "error", err)
	}
}

func (p portal) report(w http.ResponseWriter, r *http.Request, tenant string) {
	if p.reportPrefix == "" {
		http.Error(w, "B1 확정 리포트 연동 대기 중입니다.", http.StatusNotFound)
		return
	}
	data, err := p.read(r.Context(), p.reportBucket, p.reportPrefix+tenant+"/latest.json")
	if errors.Is(err, errMissing) {
		http.Error(w, "게시된 확정 리포트가 없습니다.", http.StatusNotFound)
		return
	}
	var doc struct {
		Tenant string          `json:"tenant_id"`
		Report json.RawMessage `json:"report"`
	}
	key := p.reportPrefix + tenant + "/latest.json"
	if err != nil || json.Unmarshal(data, &doc) != nil || doc.Tenant != tenant || len(doc.Report) == 0 || string(doc.Report) == "null" {
		warnReadFailed(tenant, key, err)
		http.Error(w, "확정 리포트를 조회할 수 없습니다.", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(doc.Report)
}

// warnReadFailed logs why a 502 was returned. Object bodies are never logged.
func warnReadFailed(tenant, key string, err error) {
	if err == nil {
		err = errors.New("object is not valid JSON or belongs to another tenant")
	}
	slog.Warn("portal read failed", "tenant", tenant, "key", key, "error", err)
}

type settings struct {
	common             config.Common
	addr, statusPrefix string
	shutdownTimeout    time.Duration
}

func load() (settings, error) {
	var cfg settings
	var err error
	if cfg.common, err = loadCommon(); err != nil {
		return cfg, err
	}
	prefix, err := s3x.Prefix()
	if err != nil {
		return cfg, err
	}
	portalPrefix, err := config.Lookup("PORTAL_PREFIX", "portal")
	if err != nil {
		return cfg, err
	}
	cfg.statusPrefix = prefix + s3x.NormalizePrefix(portalPrefix)
	cfg.addr, err = config.Lookup("PORTAL_LISTEN_ADDR", ":8080")
	if err != nil {
		return cfg, err
	}
	if cfg.addr == "" {
		return cfg, errors.New("PORTAL_LISTEN_ADDR must not be empty")
	}
	timeout, err := config.Lookup("SHUTDOWN_TIMEOUT_SECONDS", "25")
	if err != nil {
		return cfg, err
	}
	cfg.shutdownTimeout, err = config.ParseDuration("SHUTDOWN_TIMEOUT_SECONDS", timeout)
	if err != nil || cfg.shutdownTimeout <= 0 {
		return cfg, errors.New("invalid SHUTDOWN_TIMEOUT_SECONDS")
	}
	return cfg, nil
}

// loadCommon builds the shared logging/telemetry settings. Unlike
// config.LoadCommon it does not require SITE_ID, which existing portal-web
// deployments do not set.
func loadCommon() (config.Common, error) {
	var c config.Common
	var err error
	if c.SiteID, err = config.Lookup("SITE_ID", ""); err != nil {
		return c, err
	}
	hostname, _ := os.Hostname()
	if c.InstanceID, err = config.Lookup("INSTANCE_ID", hostname); err != nil {
		return c, err
	}
	if c.LogLevel, err = config.Lookup("LOG_LEVEL", "info"); err != nil {
		return c, err
	}
	var level slog.Level
	if level.UnmarshalText([]byte(c.LogLevel)) != nil {
		return c, errors.New("invalid LOG_LEVEL")
	}
	// Default matches the other services so the chart can scrape one port.
	port, err := config.Lookup("ADMIN_PORT", "9090")
	if err != nil {
		return c, err
	}
	if c.AdminPort, err = strconv.Atoi(port); err != nil || c.AdminPort < 1 || c.AdminPort > 65535 {
		return c, errors.New("ADMIN_PORT must be between 1 and 65535")
	}
	return c, nil
}

func (cfg settings) logStartup(reports bool, accounts int) {
	slog.Info("portal-web starting", "addr", cfg.addr, "admin_port", cfg.common.AdminPort,
		"status_prefix", cfg.statusPrefix, "reports", reports, "accounts", accounts)
}

func (cfg settings) run(ctx context.Context) error {
	meter, shutdownTelemetry, err := obs.Setup(service, cfg.common)
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = shutdownTelemetry(stop)
	}()
	if err := logx.Setup(service, cfg.common); err != nil {
		return err
	}
	data, err := os.ReadFile(os.Getenv("PORTAL_USERS_FILE"))
	if err != nil {
		return fmt.Errorf("read portal accounts: %w", err)
	}
	var users map[string]account
	if err := json.Unmarshal(data, &users); err != nil || len(users) == 0 {
		return errors.New("invalid portal accounts")
	}
	tenantID := regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	for username, acct := range users {
		if username == "" || strings.Contains(username, ":") || acct.Password == "" || !tenantID.MatchString(acct.Tenant) {
			return errors.New("invalid portal account")
		}
	}
	bucket := os.Getenv("S3_BUCKET")
	if bucket == "" || os.Getenv("S3_ENDPOINT") == "" {
		return errors.New("S3_BUCKET and S3_ENDPOINT are required")
	}
	client, err := s3x.New(ctx)
	if err != nil {
		return err
	}
	read := func(ctx context.Context, bucket, key string) ([]byte, error) {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		obj, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil {
			var noKey *types.NoSuchKey
			var api smithy.APIError
			if errors.As(err, &noKey) || (errors.As(err, &api) && (api.ErrorCode() == "NoSuchKey" || api.ErrorCode() == "NotFound")) {
				return nil, errMissing
			}
			return nil, err
		}
		defer func() { _ = obj.Body.Close() }()
		const maxBytes = 1 << 20
		data, err := io.ReadAll(io.LimitReader(obj.Body, maxBytes+1))
		if len(data) > maxBytes {
			return nil, errors.New("portal object too large")
		}
		return data, err
	}
	reportBucket := os.Getenv("PORTAL_REPORTS_BUCKET")
	reportPrefix := s3x.NormalizePrefix(os.Getenv("PORTAL_REPORTS_PREFIX"))
	if reportPrefix != "" && reportBucket == "" {
		return errors.New("PORTAL_REPORTS_BUCKET is required when reports are configured")
	}
	p := portal{users: users, read: read, statusBucket: bucket, statusPrefix: cfg.statusPrefix, reportBucket: reportBucket, reportPrefix: reportPrefix}
	handler, err := instrument(meter, p.handler())
	if err != nil {
		return err
	}
	probe := admin.New(cfg.common.AdminPort, nil)
	if err := probe.Start(); err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = probe.Shutdown(stop)
	}()
	stopDraining := context.AfterFunc(ctx, probe.SetDraining)
	defer stopDraining()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
	listener, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return err
	}
	// Leave time for lifecycle.Run to observe the shutdown result.
	drainTimeout := cfg.shutdownTimeout - min(time.Second, cfg.shutdownTimeout/2)
	cfg.logStartup(reportPrefix != "", len(users))
	return serve(ctx, server, listener, drainTimeout)
}

func serve(ctx context.Context, server *http.Server, listener net.Listener, timeout time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if err := server.Shutdown(drain); err != nil {
			return errors.Join(err, server.Close())
		}
		return nil
	}
}

func main() {
	cfg, err := load()
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	lifecycle.Run(cfg.run, cfg.shutdownTimeout)
}

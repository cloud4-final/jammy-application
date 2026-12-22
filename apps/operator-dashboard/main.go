package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/dbx"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const service = "operator-dashboard"

func dashboardPoolConfig() (*pgxpool.Config, error) {
	cfg, err := dbx.LoadConfig()
	if err != nil {
		return nil, err
	}
	conn := cfg.ConnConfig
	// Use the same multi-host selection as libpq: a read-write DSN
	// selects the primary even though the dashboard session is read-only.
	if conn.ValidateConnect != nil &&
		reflect.ValueOf(conn.ValidateConnect).Pointer() == reflect.ValueOf(pgconn.ValidateConnectTargetSessionAttrsReadWrite).Pointer() {
		conn.ValidateConnect = pgconn.ValidateConnectTargetSessionAttrsPrimary
	}
	delete(conn.RuntimeParams, "options")
	conn.RuntimeParams["default_transaction_read_only"] = "on"
	// Detect a dead former primary before issuing the first read on a
	// reused connection. Acquire discards it and tries the next host.
	cfg.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return true }
	return cfg, nil
}

func adminProbe(port int, ping func(context.Context) bool) *admin.Server {
	return admin.NewWithMiddleware(port, map[string]func(context.Context) bool{"postgres": ping}, dashboardAdmin)
}

func dashboardAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimRight(r.URL.Path, "/")
		switch p {
		case "/livez", "/readyz", "/metrics":
			if p != r.URL.Path {
				redirectSlash(w, r, p)
				return
			}
		default:
			detail(w, 404, "Not Found")
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			detail(w, 405, "Method Not Allowed")
			return
		}
		if p == "/livez" {
			w.Header()["Content-Type"] = nil
			_, _ = w.Write([]byte("ok"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func run(ctx context.Context, cfg config.Common, settings settings, poolConfig *pgxpool.Config) error {
	meter, shutdownTelemetry, err := obs.Setup(service, cfg)
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = shutdownTelemetry(stop)
	}()
	if err := logx.Setup(service, cfg); err != nil {
		return err
	}
	upstream := newUpstreamClient()
	defer upstream.CloseIdleConnections()
	var probe *admin.Server
	var appHandler http.Handler
	if settings.readURL != "" {
		load, err := s3Snapshot(ctx, settings.snapshotPrefix)
		if err != nil {
			return err
		}
		appHandler = newProxyApp(settings, upstream, load)
	} else {
		pool, err := dbx.OpenConfig(ctx, poolConfig)
		if err != nil {
			return err
		}
		defer pool.Close()
		appHandler = newApp(pool, settings, upstream)
		probe = adminProbe(cfg.AdminPort, func(ctx context.Context) bool { return pool.Ping(ctx) == nil })
		if err := probe.Start(); err != nil {
			return err
		}
		defer func() {
			stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			_ = probe.Shutdown(stop)
		}()
	}

	listener, err := net.Listen("tcp", ":"+strconv.Itoa(cfg.HTTPPort))
	if err != nil {
		return err
	}
	drain := cfg.ShutdownTimeout / 2
	if cfg.ShutdownTimeout > 2*time.Second {
		drain = cfg.ShutdownTimeout - time.Second
	}
	handler, err := instrument(meter, appHandler)
	if err != nil {
		return err
	}
	logStartup(settings, cfg.HTTPPort, cfg.AdminPort)
	return serve(ctx, listener, handler, probe, drain)
}

func newServer(handler http.Handler) *http.Server {
	return &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 5 * time.Second}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(status int) {
	s.status = status
	s.ResponseWriter.WriteHeader(status)
}

// instrument records http.server.request.duration like ingest-go. The route
// label is the matched route group, never the raw path.
func instrument(meter metric.Meter, next http.Handler) (http.Handler, error) {
	duration, err := meter.Float64Histogram("http.server.request.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(recorder, r)
		matched := route(strings.ToValidUTF8(r.URL.Path, "\uFFFD"))
		if matched == "" {
			matched = "unmatched"
		}
		duration.Record(r.Context(), time.Since(started).Seconds(), metric.WithAttributes(
			attribute.String("http.request.method", r.Method),
			attribute.String("http.route", matched),
			attribute.Int("http.response.status_code", recorder.status),
		))
	}), nil
}

func logStartup(cfg settings, httpPort, adminPort int) {
	slog.Info("operator-dashboard started", "http_port", httpPort, "admin_port", adminPort,
		"users", len(cfg.users), "upstream", cfg.upstream, "state_max_age_s", cfg.stateMaxAge,
		"grace_s", cfg.graceSeconds)
}

func logStartupError(w io.Writer, err error) {
	_, _ = fmt.Fprintln(w, err)
}

func serve(ctx context.Context, listener net.Listener, handler http.Handler, probe *admin.Server, drain time.Duration) error {
	server := newServer(handler)
	finished := make(chan error, 1)
	go func() { finished <- server.Serve(listener) }()
	select {
	case err := <-finished:
		return err
	case <-ctx.Done():
	}
	if probe != nil {
		probe.SetDraining()
	}
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), drain)
	defer cancel()
	if err := server.Shutdown(stop); err != nil {
		return errors.Join(err, server.Close())
	}
	return nil
}

func main() {
	if err := start(); err != nil {
		logStartupError(os.Stderr, err)
		os.Exit(1)
	}
}

func start() error {
	settings, err := loadSettings()
	if err != nil {
		return err
	}
	var cfg config.Common
	var poolConfig *pgxpool.Config
	if settings.readURL != "" {
		cfg, err = config.LoadCommonNoSite()
		cfg.HTTPPort = 8080
		cfg.ShutdownTimeout = 5 * time.Second
	} else {
		cfg, err = config.LoadCommon()
		if err == nil {
			poolConfig, err = dashboardPoolConfig()
		}
	}
	if err != nil {
		return err
	}
	lifecycle.Run(func(ctx context.Context) error { return run(ctx, cfg, settings, poolConfig) }, cfg.ShutdownTimeout)
	return nil
}

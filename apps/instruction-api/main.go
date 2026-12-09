package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cloud4-final/jammy-application/apps/instruction-api/internal/api"
	"github.com/cloud4-final/jammy-application/apps/instruction-api/internal/repo"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/dbx"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
)

const service = "instruction-api"

// headerTimeout closes connections that do not finish their headers in time.
const headerTimeout = 5 * time.Second

// Public server limits: readTimeout bounds the whole request including the body,
// writeTimeout exceeds repo.AcquireTimeout plus repo.QueryTimeout, and
// idleTimeout closes unused keep-alive connections.
const (
	readTimeout  = 10 * time.Second
	writeTimeout = 15 * time.Second
	idleTimeout  = 60 * time.Second
)

type settings struct {
	config.Common
	auth          *hmacauth.Auth
	options       api.Options
	controlEvents bool
	fence         *leasefence.Fence
}

// load reads and validates every setting without opening connections.
func load() (settings, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return settings{}, err
	}
	keysFile, err := config.Lookup("HMAC_KEYS_FILE", "")
	if err != nil {
		return settings{}, err
	}
	if keysFile == "" {
		return settings{}, errors.New("HMAC_KEYS_FILE is required")
	}
	skewValue, err := config.Lookup("HMAC_MAX_SKEW_SECONDS", "300")
	if err != nil {
		return settings{}, err
	}
	maxSkew, err := strconv.ParseInt(skewValue, 10, 64)
	if err != nil || maxSkew < 1 {
		return settings{}, errors.New("invalid HMAC_MAX_SKEW_SECONDS")
	}
	auth, err := hmacauth.Load(keysFile, maxSkew)
	if err != nil {
		return settings{}, err
	}
	var headers hmacauth.Headers
	for _, header := range []struct {
		name, fallback string
		dest           *string
	}{
		{"HMAC_KEY_ID_HEADER", hmacauth.DefaultHeaders.KeyID, &headers.KeyID},
		{"HMAC_TIMESTAMP_HEADER", hmacauth.DefaultHeaders.Timestamp, &headers.Timestamp},
		{"HMAC_SIGNATURE_HEADER", hmacauth.DefaultHeaders.Signature, &headers.Signature},
	} {
		value, err := config.Lookup(header.name, header.fallback)
		if err != nil {
			return settings{}, err
		}
		if *header.dest = strings.TrimSpace(value); *header.dest == "" {
			return settings{}, fmt.Errorf("invalid %s: must not be empty", header.name)
		}
	}
	auth = auth.WithHeaders(headers)
	bodyValue, err := config.Lookup("INSTRUCTION_MAX_BODY_BYTES", "65536")
	if err != nil {
		return settings{}, err
	}
	maxBody, err := config.ParseSize(bodyValue)
	if err != nil || maxBody <= 0 {
		return settings{}, errors.New("invalid INSTRUCTION_MAX_BODY_BYTES")
	}
	options := api.Options{MaxBody: maxBody}
	for _, list := range []struct {
		name     string
		fallback []string
		dest     *[]string
	}{
		{"LEASE_EPOCH_HEADER", api.DefaultEpochHeaders, &options.EpochHeaders},
		{"INSTRUCTION_ID_FIELD", api.DefaultIDFields, &options.IDFields},
		{"INSTRUCTION_POST_PATHS", api.DefaultPostPaths, &options.PostPaths},
	} {
		if *list.dest, err = csvSetting(list.name, list.fallback); err != nil {
			return settings{}, err
		}
	}
	for _, path := range options.PostPaths {
		if !strings.HasPrefix(path, "/") {
			return settings{}, errors.New("invalid INSTRUCTION_POST_PATHS: entries must start with '/'")
		}
	}
	eventsValue, err := config.Lookup("CONTROL_EVENTS_ENABLED", "false")
	if err != nil {
		return settings{}, err
	}
	controlEvents, err := config.ParseBool(eventsValue)
	if err != nil {
		return settings{}, errors.New("invalid CONTROL_EVENTS_ENABLED")
	}
	fence, err := leasefence.FromEnv(common.SiteID)
	if err != nil {
		return settings{}, err
	}
	return settings{Common: common, auth: auth, options: options, controlEvents: controlEvents, fence: fence}, nil
}

// csvSetting reads a comma-separated list, trims the entries, drops empty ones
// and duplicates, and rejects a list with no entries.
func csvSetting(name string, fallback []string) ([]string, error) {
	value, err := config.Lookup(name, strings.Join(fallback, ","))
	if err != nil {
		return nil, err
	}
	var items []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" && !slices.Contains(items, item) {
			items = append(items, item)
		}
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("invalid %s: must not be empty", name)
	}
	return items, nil
}

func (cfg settings) run(ctx context.Context) error {
	if err := logx.Setup(service, cfg.Common); err != nil {
		return err
	}
	meter, stopTelemetry, err := obs.Setup(service, cfg.Common)
	if err != nil {
		return err
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = stopTelemetry(flush)
	}()
	pool, err := dbx.Open(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := repo.New(pool, cfg.SiteID, cfg.controlEvents, cfg.fence)
	handler, err := api.New(cfg.auth, store, cfg.options, meter)
	if err != nil {
		return err
	}
	logStartup(cfg, pool.Config().MaxConns)
	probe := admin.New(cfg.AdminPort, map[string]func(context.Context) bool{"postgres": store.Ping})
	if err := probe.Start(); err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = probe.Shutdown(stop)
	}()

	listener, err := net.Listen("tcp", ":"+strconv.Itoa(cfg.HTTPPort))
	if err != nil {
		return err
	}
	return serve(ctx, listener, handler, probe, drainTimeout(cfg.ShutdownTimeout))
}

// logStartup logs the non-secret configuration once, after the settings are loaded.
func logStartup(cfg settings, poolMax int32) {
	slog.Info("instruction-api starting", "site", cfg.SiteID, "http_port", cfg.HTTPPort, "admin_port", cfg.AdminPort,
		"pool_max", poolMax, "write_fence", cfg.fence != nil, "control_events", cfg.controlEvents,
		"max_body_bytes", cfg.options.MaxBody, "post_paths", cfg.options.PostPaths)
}

// serve runs the public server until ctx is canceled, then marks the probe
// draining and waits for in-flight requests up to drain.
func serve(ctx context.Context, listener net.Listener, handler http.Handler, probe *admin.Server, drain time.Duration) error {
	server := &http.Server{Handler: handler, ReadHeaderTimeout: headerTimeout, ReadTimeout: readTimeout,
		WriteTimeout: writeTimeout, IdleTimeout: idleTimeout}
	finished := make(chan error, 1)
	go func() { finished <- server.Serve(listener) }()
	select {
	case err := <-finished:
		return err
	case <-ctx.Done():
	}
	probe.SetDraining()
	drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), drain)
	defer cancel()
	if err := server.Shutdown(drainCtx); err != nil {
		return errors.Join(err, server.Close())
	}
	return nil
}

// drainTimeout finishes before the lifecycle deadline forces an exit.
func drainTimeout(shutdown time.Duration) time.Duration {
	if shutdown > 2*time.Second {
		return shutdown - time.Second
	}
	return shutdown / 2
}

func main() {
	cfg, err := load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	lifecycle.Run(cfg.run, cfg.ShutdownTimeout)
}

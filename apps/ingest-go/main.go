package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/cloud4-final/jammy-application/apps/ingest-go/internal/leasegate"
	"github.com/cloud4-final/jammy-application/apps/ingest-go/internal/server"
	"github.com/cloud4-final/jammy-application/apps/ingest-go/internal/sinkdb"
	"github.com/cloud4-final/jammy-application/apps/ingest-go/internal/sinkjs"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/dbx"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/natsx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/metric"
)

type settings struct {
	config.Common
	intake            server.Config
	stream            string
	maxAge            time.Duration
	maxBytes          int64
	retention         jetstream.RetentionPolicy
	discard           jetstream.DiscardPolicy
	quarantineAge     time.Duration
	quarantineBytes   int64
	replicas          int
	quarantineReps    int
	publishRetryTotal time.Duration
	fence             *leasefence.Fence
	leaseGrace        time.Duration // 0: lease gate off
}

// summary lists the effective settings for the startup line. It holds no URLs or credentials.
func (cfg settings) summary() []any {
	attrs := []any{
		"version", buildVersion(), "site", cfg.SiteID, "mode", cfg.PipelineMode,
		"max_body_bytes", cfg.intake.MaxBody, "max_decoded_bytes", cfg.intake.MaxDecoded,
		"max_inflight", cfg.intake.Inflight, "inflight_bytes", cfg.intake.InflightBytes,
		"gate_max_past", cfg.intake.Gate.MaxPast.String(), "gate_max_future", cfg.intake.Gate.MaxFuture.String(),
		"replay_enabled", cfg.intake.Replay != nil,
	}
	if cfg.PipelineMode == "jetstream" {
		retention, discard := "limits", "new"
		if cfg.retention == jetstream.InterestPolicy {
			retention = "interest"
		}
		if cfg.discard == jetstream.DiscardOld {
			discard = "old"
		}
		return append(attrs,
			"stream", cfg.stream, "js_retention", retention, "js_discard", discard,
			"js_replicas", cfg.replicas, "quarantine_replicas", cfg.quarantineReps,
			"js_max_age", cfg.maxAge.String(), "js_max_bytes", cfg.maxBytes,
			"publish_retry_total", cfg.publishRetryTotal.String(),
			"lease_gate", cfg.leaseGrace.String())
	}
	return append(attrs, "write_fence", cfg.fence != nil)
}

// buildVersion is the VCS revision stamped into the binary, or "unknown".
func buildVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				return setting.Value[:min(len(setting.Value), 12)]
			}
		}
	}
	return "unknown"
}

func load() (settings, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return settings{}, err
	}
	cfg := settings{Common: common, intake: server.Config{Instance: common.InstanceID}}
	for _, setting := range []struct {
		name, fallback string
		dest           *int64
	}{
		{"INGEST_MAX_BODY_BYTES", "16MiB", &cfg.intake.MaxBody},
		{"INGEST_MAX_DECOMPRESSED_BYTES", "64MiB", &cfg.intake.MaxDecoded},
		{"INGEST_INFLIGHT_BYTES", "768MiB", &cfg.intake.InflightBytes},
		{"JS_MAX_BYTES", "60GiB", &cfg.maxBytes},
		{"QUARANTINE_MAX_BYTES", "1GiB", &cfg.quarantineBytes},
	} {
		value, err := config.Lookup(setting.name, setting.fallback)
		if err != nil {
			return settings{}, err
		}
		*setting.dest, err = config.ParseSize(value)
		if err != nil || *setting.dest <= 0 {
			return settings{}, fmt.Errorf("invalid %s", setting.name)
		}
	}
	if err := cfg.intake.ValidateInflightBudget(); err != nil {
		return settings{}, err
	}
	for _, setting := range []struct {
		name, fallback string
		dest           *time.Duration
	}{
		{"GATE_MAX_PAST", "24h", &cfg.intake.Gate.MaxPast},
		{"GATE_MAX_FUTURE", "5m", &cfg.intake.Gate.MaxFuture},
		{"JS_MAX_AGE", "45m", &cfg.maxAge},
		{"QUARANTINE_MAX_AGE", "168h", &cfg.quarantineAge},
		{"PUBLISH_RETRY_TOTAL", "3s", &cfg.publishRetryTotal},
	} {
		value, err := config.Lookup(setting.name, setting.fallback)
		if err != nil {
			return settings{}, err
		}
		*setting.dest, err = config.ParseDuration(setting.name, value)
		if err != nil {
			return settings{}, err
		}
	}
	if cfg.quarantineAge <= 0 {
		return settings{}, errors.New("QUARANTINE_MAX_AGE must be positive")
	}
	if cfg.publishRetryTotal <= 0 {
		return settings{}, errors.New("PUBLISH_RETRY_TOTAL must be positive")
	}
	value, err := config.Lookup("INGEST_MAX_INFLIGHT", "64")
	if err != nil {
		return settings{}, err
	}
	inflight, err := strconv.ParseUint(value, 10, 31)
	if err != nil || inflight == 0 {
		return settings{}, errors.New("invalid INGEST_MAX_INFLIGHT")
	}
	cfg.intake.Inflight = int(inflight)
	// INGEST_REPLAY_KEYS_FILE enables the authenticated replay contract. It holds
	// {"replay": "<secret>"}; without it every replay request is rejected.
	replayKeys, err := config.Lookup("INGEST_REPLAY_KEYS_FILE", "")
	if err != nil {
		return settings{}, err
	}
	if replayKeys != "" {
		auth, err := hmacauth.Load(replayKeys, 300)
		if err != nil {
			return settings{}, errors.New("invalid INGEST_REPLAY_KEYS_FILE")
		}
		cfg.intake.Replay = auth.WithHeaders(hmacauth.ReplayHeaders)
	}
	if cfg.replicas, err = replicas("JS_REPLICAS", "1"); err != nil {
		return settings{}, err
	}
	if cfg.quarantineReps, err = replicas("QUARANTINE_REPLICAS", strconv.Itoa(cfg.replicas)); err != nil {
		return settings{}, err
	}
	if common.PipelineMode == "jetstream" {
		retention, err := config.Lookup("JS_RETENTION", "limits")
		if err != nil {
			return settings{}, err
		}
		switch retention {
		case "limits":
			cfg.retention = jetstream.LimitsPolicy
		case "interest":
			cfg.retention = jetstream.InterestPolicy
		default:
			return settings{}, errors.New("invalid JS_RETENTION: expected limits or interest")
		}
		discard, err := config.Lookup("JS_DISCARD", "new")
		if err != nil {
			return settings{}, err
		}
		switch discard {
		case "new":
			cfg.discard = jetstream.DiscardNew
		case "old":
			cfg.discard = jetstream.DiscardOld
		default:
			return settings{}, errors.New("invalid JS_DISCARD: expected new or old")
		}
		natsURL, err := config.Lookup("NATS_URL", "")
		if err != nil {
			return settings{}, err
		}
		if natsURL == "" {
			return settings{}, errors.New("NATS_URL is required")
		}
		cfg.stream, err = config.Lookup("INGEST_STREAM", "")
		if err != nil {
			return settings{}, err
		}
		if cfg.stream == "" {
			return settings{}, errors.New("INGEST_STREAM is required")
		}
		if strings.ContainsAny(cfg.stream, ">*. /\\\t\r\n") {
			return settings{}, errors.New("invalid INGEST_STREAM")
		}
		if cfg.leaseGrace, err = leaseGate(); err != nil {
			return settings{}, err
		}
	} else {
		if _, err := dbx.LoadConfig(); err != nil {
			return settings{}, err
		}
		cfg.fence, err = leasefence.FromEnv(common.SiteID)
		if err != nil {
			return settings{}, err
		}
	}
	return cfg, nil
}

// leaseGate reads the optional ingest lease gate. Only the active-site ingest
// (A) enables it; the standby site always accepts into its own stream.
func leaseGate() (time.Duration, error) {
	value, err := config.Lookup("INGEST_LEASE_GATE", "false")
	if err != nil {
		return 0, err
	}
	enabled, err := config.ParseBool(value)
	if err != nil {
		return 0, fmt.Errorf("invalid INGEST_LEASE_GATE: %w", err)
	}
	if !enabled {
		return 0, nil
	}
	if _, err := dbx.LoadConfig(); err != nil {
		return 0, err
	}
	value, err = config.Lookup("INGEST_LEASE_GATE_SECONDS", "165")
	if err != nil {
		return 0, err
	}
	if number, err := strconv.ParseUint(value, 10, 63); err != nil || number == 0 {
		return 0, errors.New("INGEST_LEASE_GATE_SECONDS must be a positive integer")
	}
	return config.ParseDuration("INGEST_LEASE_GATE_SECONDS", value)
}

// replicas reads a JetStream replica count. Only jetstream mode uses it.
func replicas(name, fallback string) (int, error) {
	value, err := config.Lookup(name, fallback)
	if err != nil {
		return 0, err
	}
	count, err := strconv.Atoi(value)
	if err != nil || count < 1 || count > 5 {
		return 0, fmt.Errorf("invalid %s", name)
	}
	return count, nil
}

func (cfg settings) backend(ctx context.Context, meter metric.Meter) (server.Backend, func(), error) {
	if cfg.PipelineMode == "direct-db" {
		pool, err := dbx.Open(ctx)
		if err != nil {
			return nil, nil, err
		}
		return sinkdb.New(pool, cfg.intake.Gate.MaxPast, cfg.fence), pool.Close, nil
	}
	nc, err := natsx.Connect()
	if err != nil {
		return nil, nil, err
	}
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(4096))
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	sink, err := sinkjs.New(js, nc.IsConnected, cfg.stream, cfg.maxAge, cfg.maxBytes,
		cfg.quarantineAge, cfg.quarantineBytes, cfg.replicas, cfg.quarantineReps,
		cfg.retention, cfg.discard, cfg.publishRetryTotal, meter)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	return sink, nc.Close, nil
}

func (cfg settings) run(ctx context.Context) error {
	meter, stopTelemetry, err := obs.Setup("ingest", cfg.Common)
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = stopTelemetry(stop)
	}()
	if err := logx.Setup("ingest", cfg.Common); err != nil {
		return err
	}
	slog.Info("ingest started", cfg.summary()...)
	sink, closeSink, err := cfg.backend(ctx, meter)
	if err != nil {
		return err
	}
	defer closeSink()
	handler, err := server.New(cfg.intake, sink, meter)
	if err != nil {
		return err
	}
	if cfg.leaseGrace > 0 {
		pool, err := dbx.Open(ctx)
		if err != nil {
			return err
		}
		defer pool.Close()
		handler.SetGate(leasegate.New(cfg.SiteID, cfg.leaseGrace, pool).Check)
	}
	probe := admin.New(cfg.AdminPort, map[string]func(context.Context) bool{"store": handler.Ready})
	if err := probe.Start(); err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = probe.Shutdown(stop)
	}()

	listener, err := net.Listen("tcp", ":"+strconv.Itoa(cfg.HTTPPort))
	if err != nil {
		return err
	}
	// No WriteTimeout: it would cut responses while storage is pending. Storage has its own deadline.
	httpServer := &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 120 * time.Second,
	}
	finished := make(chan error, 1)
	go func() { finished <- httpServer.Serve(listener) }()
	maintenance, cancelMaintenance := context.WithCancel(ctx)
	maintained := make(chan struct{})
	go func() {
		defer close(maintained)
		handler.Maintain(maintenance, sink)
	}()
	defer func() {
		cancelMaintenance()
		<-maintained
	}()

	select {
	case err := <-finished:
		return err
	case <-ctx.Done():
		slog.Info("ingest stopping")
		handler.Drain()
		probe.SetDraining()
		drain, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := httpServer.Shutdown(drain); err != nil {
			return errors.Join(err, httpServer.Close())
		}
		return nil
	}
}

func main() {
	cfg, err := load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	lifecycle.Run(cfg.run, cfg.ShutdownTimeout)
}

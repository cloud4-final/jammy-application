// Command evt-relay publishes changes of seven Jammy tables in the A-main
// database to the evt-* JetStream streams.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"time"

	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/publish"
	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/relay"
	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/tables"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/dbx"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/natsx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/nats-io/nats.go/jetstream"
)

const service = "evt-relay"

type settings struct {
	config.Common
	relay         relay.Config
	createStreams bool
	replicas      int
	maxAge        time.Duration
}

var siteToken = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

func load() (settings, error) {
	var cfg settings
	common, err := config.LoadCommon()
	if err != nil {
		return cfg, err
	}
	cfg.Common = common
	for _, name := range []string{"DATABASE_URL", "NATS_URL"} {
		value, err := config.Required(name)
		if err != nil {
			return cfg, err
		}
		if name == "NATS_URL" {
			if err := natsx.ValidateURL(value); err != nil {
				return cfg, err
			}
		}
	}
	r := &cfg.relay
	if r.Site, err = config.Required("EVT_SUBJECT_SITE"); err != nil {
		return cfg, err
	}
	if !siteToken.MatchString(r.Site) {
		return cfg, errors.New("EVT_SUBJECT_SITE must match ^[a-z0-9][a-z0-9-]*$")
	}
	if r.Name, err = config.Lookup("EVT_RELAY_NAME", service); err != nil {
		return cfg, err
	}
	if r.Name == "" {
		return cfg, errors.New("EVT_RELAY_NAME must not be empty")
	}
	names, err := config.List("EVT_TABLES", "instructions,commands,compliance,leader_generation,site_lease_state,summary_1m,incidents")
	if err != nil {
		return cfg, err
	}
	if r.Tables, err = tables.Select(names); err != nil {
		return cfg, err
	}
	if r.StartMode, err = config.Lookup("EVT_START_MODE", "all"); err != nil {
		return cfg, err
	}
	if r.StartMode != "all" && r.StartMode != "now" {
		return cfg, errors.New("EVT_START_MODE must be all or now")
	}
	if cfg.createStreams, err = config.Bool("EVT_CREATE_STREAMS", "false"); err != nil {
		return cfg, err
	}
	batch, err := config.IntRange("EVT_BATCH_SIZE", "500", 1, 10000)
	if err != nil {
		return cfg, err
	}
	replicas, err := config.IntRange("EVT_STREAM_REPLICAS", "3", 1, 5)
	if err != nil {
		return cfg, err
	}
	cfg.replicas, r.BatchSize = int(replicas), int(batch)
	if r.PollInterval, err = config.DurationRange("EVT_POLL_INTERVAL", "2s", time.Second, 0); err != nil {
		return cfg, err
	}
	if r.StatusInterval, err = config.DurationRange("EVT_STATUS_POLL_INTERVAL", "30s", time.Second, 0); err != nil {
		return cfg, err
	}
	if r.Lookback, err = config.DurationRange("EVT_SUMMARY_LOOKBACK", "2h", 0, 24*time.Hour); err != nil {
		return cfg, err
	}
	if cfg.maxAge, err = config.Duration("EVT_STREAM_MAX_AGE", "72h"); err != nil {
		return cfg, err
	}
	r.PrepareRetry = 30 * time.Second
	r.BatchTimeout = max(time.Second, cfg.ShutdownTimeout-2*time.Second)
	return cfg, nil
}

func (cfg settings) classes() []string {
	var classes []string
	for _, class := range tables.Classes {
		for _, spec := range cfg.relay.Tables {
			if spec.Class == class {
				classes = append(classes, class)
				break
			}
		}
	}
	return classes
}

func (cfg settings) run(ctx context.Context) error {
	if err := logx.Setup(service, cfg.Common); err != nil {
		return err
	}
	meter, stop, err := obs.Setup(service, cfg.Common)
	if err != nil {
		return err
	}
	shutdownCtx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), time.Second)
	}
	defer func() {
		c, cancel := shutdownCtx()
		defer cancel()
		_ = stop(c)
	}()
	pool, err := dbx.Open(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	nc, err := natsx.Connect()
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(asyncMaxPending(cfg.relay.BatchSize)))
	if err != nil {
		return err
	}
	logStartup(cfg, pool.Config().MaxConns)
	pub := publish.New(js, nc.IsConnected, cfg.relay.Site, cfg.classes(), cfg.createStreams, cfg.replicas, cfg.maxAge)
	probe := admin.New(cfg.AdminPort, map[string]func(context.Context) bool{
		"database": func(c context.Context) bool { return pool.Ping(c) == nil },
		"nats":     func(context.Context) bool { return nc.IsConnected() },
		"streams":  pub.Check,
	})
	if err := probe.Start(); err != nil {
		return err
	}
	defer func() {
		c, cancel := shutdownCtx()
		defer cancel()
		_ = probe.Shutdown(c)
	}()
	r, err := relay.New(ctx, cfg.relay, pool, pub, meter)
	if err != nil {
		return err
	}
	go func() {
		<-ctx.Done()
		probe.SetDraining()
	}()
	err = r.Run(ctx)
	probe.SetDraining()
	_ = nc.Drain()
	pool.Close()
	return err
}

// defaultAsyncMaxPending is the nats.go default for unacked async publishes.
const defaultAsyncMaxPending = 256

// asyncMaxPending returns the async publish limit. A batch is published
// without waiting for acks, so the limit must cover the whole batch: above it
// nats.go stalls 200 ms and then fails the batch with ErrTooManyStalledMsgs.
func asyncMaxPending(batch int) int {
	return max(defaultAsyncMaxPending, batch)
}

// logStartup logs the non-secret configuration once, after the settings are loaded.
func logStartup(cfg settings, poolMax int32) {
	names := make([]string, 0, len(cfg.relay.Tables))
	for _, spec := range cfg.relay.Tables {
		names = append(names, spec.Name)
	}
	slog.Info("evt-relay starting", "site", cfg.relay.Site, "relay", cfg.relay.Name, "tables", names,
		"start_mode", cfg.relay.StartMode, "batch_size", cfg.relay.BatchSize,
		"async_max_pending", asyncMaxPending(cfg.relay.BatchSize),
		"poll_interval", cfg.relay.PollInterval.String(), "status_poll_interval", cfg.relay.StatusInterval.String(),
		"create_streams", cfg.createStreams, "stream_replicas", cfg.replicas, "stream_max_age", cfg.maxAge.String(),
		"pool_max", poolMax)
}

func main() {
	cfg, err := load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	lifecycle.Run(cfg.run, cfg.ShutdownTimeout)
}

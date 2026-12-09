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
	"strconv"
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
		value, err := config.Lookup(name, "")
		if err != nil {
			return cfg, err
		}
		if value == "" {
			return cfg, errors.New(name + " is required")
		}
		if name == "NATS_URL" {
			if err := natsx.ValidateURL(value); err != nil {
				return cfg, err
			}
		}
	}
	lookup := func(name, fallback string) string {
		if err != nil {
			return ""
		}
		var value string
		value, err = config.Lookup(name, fallback)
		return value
	}

	site := lookup("EVT_SUBJECT_SITE", "")
	name := lookup("EVT_RELAY_NAME", service)
	tableList := lookup("EVT_TABLES", "instructions,commands,compliance,leader_generation,site_lease_state,summary_1m,incidents")
	startMode := lookup("EVT_START_MODE", "all")
	create := lookup("EVT_CREATE_STREAMS", "false")
	batch := lookup("EVT_BATCH_SIZE", "500")
	replicas := lookup("EVT_STREAM_REPLICAS", "3")
	if err != nil {
		return cfg, err
	}
	if site == "" {
		return cfg, errors.New("EVT_SUBJECT_SITE is required")
	}
	if !siteToken.MatchString(site) {
		return cfg, errors.New("EVT_SUBJECT_SITE must match ^[a-z0-9][a-z0-9-]*$")
	}
	if name == "" {
		return cfg, errors.New("EVT_RELAY_NAME must not be empty")
	}
	names, err := config.ParseList(tableList)
	if err != nil {
		return cfg, fmt.Errorf("EVT_TABLES: %w", err)
	}
	specs, err := tables.Select(names)
	if err != nil {
		return cfg, err
	}
	if startMode != "all" && startMode != "now" {
		return cfg, errors.New("EVT_START_MODE must be all or now")
	}
	if cfg.createStreams, err = config.ParseBool(create); err != nil {
		return cfg, fmt.Errorf("EVT_CREATE_STREAMS: %w", err)
	}
	batchSize, err := intRange("EVT_BATCH_SIZE", batch, 1, 10000)
	if err != nil {
		return cfg, err
	}
	if cfg.replicas, err = intRange("EVT_STREAM_REPLICAS", replicas, 1, 5); err != nil {
		return cfg, err
	}

	var poll, status, lookback time.Duration
	for _, item := range []struct {
		name, fallback string
		dest           *time.Duration
		min, max       time.Duration
	}{
		{"EVT_POLL_INTERVAL", "2s", &poll, time.Second, 0},
		{"EVT_STATUS_POLL_INTERVAL", "30s", &status, time.Second, 0},
		{"EVT_SUMMARY_LOOKBACK", "2h", &lookback, 0, 24 * time.Hour},
		{"EVT_STREAM_MAX_AGE", "72h", &cfg.maxAge, 0, 0},
	} {
		value, err := config.Lookup(item.name, item.fallback)
		if err != nil {
			return cfg, err
		}
		if *item.dest, err = config.ParseDuration(item.name, value); err != nil {
			return cfg, err
		}
		if *item.dest < item.min {
			return cfg, fmt.Errorf("%s must be at least %s", item.name, item.min)
		}
		if item.max > 0 && *item.dest > item.max {
			return cfg, fmt.Errorf("%s must be at most %s", item.name, item.max)
		}
	}
	cfg.relay = relay.Config{
		Name: name, Site: site, StartMode: startMode, Tables: specs, BatchSize: batchSize,
		Lookback: lookback, PollInterval: poll, StatusInterval: status,
		PrepareRetry: 30 * time.Second,
		BatchTimeout: max(time.Second, cfg.ShutdownTimeout-2*time.Second),
	}
	return cfg, nil
}

func intRange(name, value string, low, high int) (int, error) {
	number, err := strconv.Atoi(value)
	if err != nil || number < low || number > high {
		return 0, fmt.Errorf("%s must be from %d to %d", name, low, high)
	}
	return number, nil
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

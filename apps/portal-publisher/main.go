package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/cloud4-final/jammy-application/apps/portal-publisher/internal/publish"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/dbx"
	"github.com/cloud4-final/jammy-application/libs/go/k8slease"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/cloud4-final/jammy-application/libs/go/s3x"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"k8s.io/client-go/kubernetes"
)

const service = "portal-publisher"

type settings struct {
	config.Common
	bucket       string
	s3Prefix     string
	portalPrefix string
	interval     int64
	election     k8slease.Config
	aws          awsPortalSettings
	liveInterval time.Duration
}

func load() (settings, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return settings{}, err
	}
	cfg := settings{Common: common}
	cfg.bucket, err = config.Lookup("S3_BUCKET", "")
	if err != nil {
		return settings{}, err
	}
	if err := cfg.aws.load(); err != nil && cfg.bucket == "" {
		return settings{}, err
	}
	if cfg.bucket == "" && cfg.aws.bucket == "" {
		return settings{}, errors.New("S3_BUCKET is required")
	}
	if cfg.s3Prefix, err = s3x.Prefix(); err != nil {
		return settings{}, err
	}
	if cfg.portalPrefix, err = config.Lookup("PORTAL_PREFIX", "portal"); err != nil {
		return settings{}, err
	}
	value, err := config.Lookup("PORTAL_INTERVAL_SECONDS", "60")
	if err != nil {
		return settings{}, err
	}
	interval, err := config.ParseDuration("PORTAL_INTERVAL_SECONDS", value)
	if err != nil {
		return settings{}, errors.New("invalid PORTAL_INTERVAL_SECONDS")
	}
	if interval < time.Second {
		return settings{}, errors.New("PORTAL_INTERVAL_SECONDS must be positive")
	}
	// Ticks run settleDelay (10s) after the interval boundary, so a shorter
	// interval would leave no room between ticks for the settle delay.
	if interval < 20*time.Second {
		return settings{}, errors.New("PORTAL_INTERVAL_SECONDS must be at least 20")
	}
	cfg.interval = int64(interval / time.Second)
	live, err := config.Lookup("PORTAL_LIVE_INTERVAL_SECONDS", "0")
	if err != nil {
		return settings{}, err
	}
	if cfg.liveInterval, err = config.ParseDuration("PORTAL_LIVE_INTERVAL_SECONDS", live); err != nil || cfg.liveInterval < 0 {
		return settings{}, errors.New("invalid PORTAL_LIVE_INTERVAL_SECONDS")
	}
	if cfg.liveInterval > 0 && cfg.aws.bucket == "" {
		return settings{}, errors.New("PORTAL_LIVE_INTERVAL_SECONDS requires PORTAL_AWS_BUCKET")
	}
	if cfg.election, err = k8slease.LoadConfig(cfg.InstanceID); err != nil {
		return settings{}, err
	}
	return cfg, nil
}

// logStartup writes the startup summary. It lists no credentials.
func (cfg settings) logStartup() {
	slog.Info("portal-publisher started", "interval_s", cfg.interval, "live_interval", cfg.liveInterval, "bucket", cfg.bucket,
		"prefix", publish.New(nil, nil, cfg.bucket, cfg.s3Prefix, cfg.portalPrefix, nil).Prefix(), "leader_election", cfg.election.Mode,
		"admin_port", cfg.AdminPort)
}

func postgresReady(pool *pgxpool.Pool) func(context.Context) bool {
	return func(ctx context.Context) bool {
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '1s'"); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, "SELECT 1")
			return err
		}) == nil
	}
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
		flush, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = stopTelemetry(flush)
	}()
	pool, err := dbx.Open(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	var store *s3.Client
	checks := map[string]func(context.Context) bool{"postgres": postgresReady(pool)}
	if cfg.bucket != "" {
		store, err = s3x.New(ctx)
		if err != nil {
			return err
		}
		checks["s3"] = publish.S3Ready(store, cfg.bucket)
	}
	counter, err := meter.Int64Counter("jammy_portal_publish")
	if err != nil {
		return err
	}
	querier := publish.PoolQuerier{Pool: pool}
	publisher := publish.New(querier, store, cfg.bucket, cfg.s3Prefix, cfg.portalPrefix, counter)
	var live func(context.Context)
	if cfg.aws.bucket != "" {
		awsCounter, err := meter.Int64Counter("jammy_portal_aws_publish")
		if err != nil {
			return err
		}
		connect := func(ctx context.Context) (publish.AWSStore, func(context.Context) (int64, error), error) {
			settings := cfg.aws
			if err := settings.load(); err != nil {
				return nil, nil, err
			}
			store, ddb, err := settings.clients(ctx)
			if err != nil {
				return nil, nil, err
			}
			return store, settings.epoch(ddb), nil
		}
		if cfg.bucket == "" {
			store, epoch, err := connect(ctx)
			if err != nil {
				return err
			}
			publisher.WithAWS(publish.NewAWS(store, cfg.aws.bucket, cfg.portalPrefix, epoch, awsCounter))
			checks["s3"] = publish.S3Ready(store, cfg.aws.bucket)
		} else {
			publisher.WithAWS(publish.NewLazyAWS(cfg.aws.bucket, cfg.portalPrefix, connect, awsCounter))
		}
		if cfg.liveInterval > 0 {
			publisherLive := publish.NewLive(querier, publish.NewLazyAWS(cfg.aws.bucket, cfg.portalPrefix, connect, nil))
			live = func(ctx context.Context) { publisherLive.Run(ctx, cfg.liveInterval) }
		}
	}
	publisher.InitCounters(ctx)
	if err := publisher.ObserveLastMinute(meter); err != nil {
		return err
	}

	probe := admin.New(cfg.AdminPort, checks)
	if err := probe.Start(); err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = probe.Shutdown(stop)
	}()
	cfg.logStartup()
	stopDraining := context.AfterFunc(ctx, probe.SetDraining)
	defer stopDraining()

	// Leave 4s of the shutdown budget for probe shutdown (1s), telemetry
	// flush (2s) and 1s of margin. Under leader election a publication stops
	// at once, so it never overlaps the next leader's.
	drain := max(cfg.ShutdownTimeout-4*time.Second, 0)
	var client kubernetes.Interface
	if cfg.election.Mode == k8slease.ModeKubernetes {
		drain = 0
		if client, err = k8slease.InClusterClient(); err != nil {
			return err
		}
	}
	elector, err := newElector(client, cfg.election, k8slease.DefaultTiming, publisher, cfg.interval, drain, live)
	if err != nil {
		return err
	}
	elector.Run(ctx)
	return nil
}

// newElector publishes on interval boundaries only while this replica holds
// the Lease (always in disabled mode).
func newElector(client kubernetes.Interface, election k8slease.Config, timing k8slease.Timing,
	job publish.Job, interval int64, drain time.Duration, live func(context.Context)) (*k8slease.Elector, error) {
	return k8slease.New(client, election, timing, k8slease.Callbacks{
		OnStartedLeading: func(ctx context.Context) {
			var wg sync.WaitGroup
			defer wg.Wait()
			if live != nil {
				wg.Go(func() { live(ctx) })
			}
			publish.Run(ctx, job, interval, drain, time.Now, publish.Sleep)
		},
	})
}

func main() {
	cfg, err := load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	lifecycle.Run(cfg.run, cfg.ShutdownTimeout)
}

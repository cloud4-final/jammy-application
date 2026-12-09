package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloud4-final/jammy-application/apps/processor-go/internal/sourcedb"
	"github.com/cloud4-final/jammy-application/apps/processor-go/internal/sourcejs"
	"github.com/cloud4-final/jammy-application/apps/processor-go/internal/state"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/dbx"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/natsx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type settings struct {
	config.Common
	streams                       []string
	consumer                      string
	ackWait, stateFlush, lookback time.Duration
	maxPending, maxDeliver, fetch int
	decodeLimit                   int64
	ratio                         float64
	dbPoolMax                     int
	fence                         *leasefence.Fence
}

// summary lists the effective settings for the startup line. It holds no URLs or credentials.
func (cfg settings) summary() []any {
	return []any{
		"version", buildVersion(), "site", cfg.SiteID, "mode", cfg.PipelineMode,
		"streams", cfg.streams, "consumer", cfg.consumer, "fetch_batch", cfg.fetch,
		"max_ack_pending", cfg.maxPending, "max_deliver", cfg.maxDeliver, "ack_wait", cfg.ackWait.String(),
		"state_flush", cfg.stateFlush.String(), "gate_max_past", cfg.lookback.String(),
		"decode_limit_bytes", cfg.decodeLimit, "db_pool_max", cfg.dbPoolMax, "write_fence", cfg.fence != nil,
	}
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
	cfg := settings{Common: common}
	cfg.fence, err = leasefence.FromEnv(common.SiteID)
	if err != nil {
		return cfg, err
	}
	for _, item := range []struct {
		name, fallback string
		dest           *time.Duration
	}{
		{"ACK_WAIT_SECONDS", "30", &cfg.ackWait},
		{"STATE_FLUSH_SECONDS", "1", &cfg.stateFlush},
		{"GATE_MAX_PAST", "24h", &cfg.lookback},
	} {
		value, err := config.Lookup(item.name, item.fallback)
		if err != nil {
			return cfg, err
		}
		*item.dest, err = config.ParseDuration(item.name, value)
		if err != nil || (*item.dest == 0 && item.name != "GATE_MAX_PAST") {
			return cfg, fmt.Errorf("invalid %s", item.name)
		}
	}
	for _, item := range []struct {
		name, fallback string
		dest           *int
	}{
		{"MAX_ACK_PENDING", "1000", &cfg.maxPending},
		{"PROCESSOR_MAX_DELIVER", "10", &cfg.maxDeliver},
		{"FETCH_BATCH", "64", &cfg.fetch},
	} {
		value, err := config.Lookup(item.name, item.fallback)
		if err != nil {
			return cfg, err
		}
		n, err := strconv.ParseUint(value, 10, 31)
		if err != nil || n == 0 {
			return cfg, fmt.Errorf("invalid %s", item.name)
		}
		*item.dest = int(n)
	}
	cfg.consumer, err = config.Lookup("CONSUMER_NAME", "processor")
	if err != nil {
		return cfg, err
	}
	if cfg.consumer == "" {
		return cfg, errors.New("CONSUMER_NAME is required")
	}
	value, err := config.Lookup("ANOMALY_DROP_RATIO", "0.5")
	if err != nil {
		return cfg, err
	}
	cfg.ratio, err = strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(cfg.ratio) || cfg.ratio <= 0 || cfg.ratio > 1 {
		return cfg, errors.New("invalid ANOMALY_DROP_RATIO")
	}
	if cfg.PipelineMode == "jetstream" {
		value, err := config.Lookup("INGEST_MAX_DECOMPRESSED_BYTES", "64MiB")
		if err != nil {
			return cfg, err
		}
		cfg.decodeLimit, err = config.ParseSize(value)
		if err != nil || cfg.decodeLimit <= 0 {
			return cfg, errors.New("invalid INGEST_MAX_DECOMPRESSED_BYTES")
		}
		streams, err := config.Lookup("NATS_STREAMS", "")
		if err != nil {
			return cfg, err
		}
		cfg.streams, err = config.ParseList(streams)
		if err != nil {
			return cfg, fmt.Errorf("invalid NATS_STREAMS: %w", err)
		}
		seen := make(map[string]struct{}, len(cfg.streams))
		for _, stream := range cfg.streams {
			if _, dup := seen[stream]; dup {
				return cfg, fmt.Errorf("invalid NATS_STREAMS: duplicate stream %q", stream)
			}
			seen[stream] = struct{}{}
		}
		natsURL, err := config.Lookup("NATS_URL", "")
		if err != nil {
			return cfg, err
		}
		if natsURL == "" {
			return cfg, errors.New("NATS_URL is required")
		}
		if err := natsx.ValidateURL(natsURL); err != nil {
			return cfg, err
		}
	}
	dbConfig, err := dbx.LoadConfig()
	if err != nil {
		return cfg, err
	}
	cfg.dbPoolMax = int(dbConfig.MaxConns)
	return cfg, nil
}

type observation struct {
	ready        atomic.Bool
	pending, lag atomic.Int64
}

func (cfg settings) run(ctx context.Context) error {
	if err := logx.Setup("processor", cfg.Common); err != nil {
		return err
	}
	meter, stop, err := obs.Setup("processor", cfg.Common)
	if err != nil {
		return err
	}
	slog.Info("processor started", cfg.summary()...)
	// stopBy is the single shutdown deadline; see shutdownDeadline.
	var stopBy time.Time
	shutdownDeadline := func() time.Time {
		if stopBy.IsZero() {
			stopBy = time.Now().Add(cfg.ShutdownTimeout - time.Second)
		}
		return stopBy
	}
	defer func() {
		c, cancel := context.WithDeadline(context.Background(), shutdownDeadline())
		defer cancel()
		_ = stop(c)
	}()
	pool, err := dbx.Open(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := state.New(pool, cfg.consumer, cfg.lookback, cfg.ratio, cfg.fence)
	store.SummaryOnly = cfg.PipelineMode == "jetstream"
	store.TxTimeout = min(10*time.Second, cfg.ackWait/2)
	numSources := max(1, len(cfg.streams))
	sources := make([]observation, numSources)
	var db dbHealth
	var nc *nats.Conn
	var js jetstream.JetStream
	if cfg.PipelineMode == "jetstream" {
		nc, err = natsx.Connect()
		if err != nil {
			return err
		}
		defer nc.Close()
		js, err = jetstream.New(nc)
		if err != nil {
			return err
		}
	}
	var assetsReady atomic.Bool
	var streamCheck func(context.Context, string) error
	if js != nil {
		streamCheck = func(check context.Context, stream string) error {
			_, err := js.Stream(check, stream)
			return err
		}
	}
	ready := func(ctx context.Context) bool {
		return checkDependencies(
			ctx,
			db.reachable.Load(),
			assetsReady.Load(),
			sources,
			cfg.streams,
			nc != nil && nc.IsConnected(),
			streamCheck,
			pool.Ping,
		)
	}
	probe := admin.New(cfg.AdminPort, map[string]func(context.Context) bool{"dependencies": ready})
	if err := probe.Start(); err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithDeadline(context.Background(), shutdownDeadline())
		defer cancel()
		_ = probe.Shutdown(c)
	}()
	batches, e1 := meter.Int64Counter("jammy_processor_batches")
	commit, e2 := meter.Float64Histogram("jammy_processor_commit_duration", metric.WithUnit("s"))
	pending, e3 := meter.Int64ObservableGauge("jammy_processor_consumer_pending")
	lag, e4 := meter.Float64ObservableGauge("jammy_processor_lag", metric.WithUnit("s"))
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		return err
	}
	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		var count, age int64
		for i := range sources {
			count += sources[i].pending.Load()
			age = max(age, sources[i].lag.Load())
		}
		o.ObserveInt64(pending, count)
		o.ObserveFloat64(lag, time.Duration(age).Seconds())
		return nil
	}, pending, lag)
	if err != nil {
		return err
	}
	defer func() { _ = reg.Unregister() }()
	record := func(ctx context.Context, result string, n int) {
		batches.Add(ctx, int64(n), metric.WithAttributes(attribute.String("result", result)))
	}
	tracer := otel.Tracer("jammy.processor")
	var workers sync.WaitGroup
	workers.Go(func() {
		primary := func(check context.Context) (bool, error) {
			var ok bool
			err := pool.QueryRow(check, "SELECT NOT pg_is_in_recovery()").Scan(&ok)
			return ok, err
		}
		prepare := func(context.Context) error { return store.Prepare(ctx) } // bounded by store.TxTimeout
		for ctx.Err() == nil {
			check, cancel := context.WithTimeout(ctx, 2*time.Second)
			db.check(check, time.Now(), pool.Ping, primary, prepare)
			cancel()
			pause(ctx, retryDelay)
		}
	})
	workers.Go(func() {
		var assetWarn warnThrottle
		for ctx.Err() == nil {
			if err := refreshAssetCache(ctx, &assetsReady, store.RefreshAssets, &assetWarn); err != nil {
				pause(ctx, retryDelay)
				continue
			}
			pause(ctx, assetRefreshInterval)
		}
	})
	workers.Go(func() {
		ticker := time.NewTicker(cfg.stateFlush)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				work, span := tracer.Start(context.WithoutCancel(ctx), "processor.flush")
				err := store.FlushLatest(work)
				if err != nil && !errors.Is(err, leasefence.ErrFenced) {
					span.RecordError(err)
					span.SetStatus(codes.Error, err.Error())
					slog.WarnContext(work, "Latest state flush failed", "error", err)
				}
				span.End()
				if err != nil && !errors.Is(err, leasefence.ErrFenced) {
					pause(ctx, retryDelay)
				}
			}
		}
	})
	for i := range sources {
		workers.Go(func() {
			source := &sources[i]
			var consumer jetstream.Consumer
			var consumerWarn, fetchWarn warnThrottle
			for ctx.Err() == nil {
				natsUp := nc == nil || nc.IsConnected()
				if !canConsume(db.reachable.Load(), db.writable.Load(), assetsReady.Load(), natsUp) {
					// A fenced standby stays ready: it is healthy, only not allowed to write.
					isStandby := standby(db.reachable.Load(), db.fenced.Load(), assetsReady.Load(), natsUp)
					source.ready.Store(isStandby)
					// A standby binds its consumer without pulling (PR #22), so it resumes at once when the fence lifts.
					if isStandby && js != nil && consumer == nil {
						if c, err := js.CreateOrUpdateConsumer(ctx, cfg.streams[i], cfg.consumerConfig(cfg.streams[i])); err == nil {
							consumer = c
						} else if consumerWarn.allow(time.Now(), err) {
							slog.WarnContext(ctx, "JetStream consumer setup failed", "stream", cfg.streams[i], "error", err)
						}
					}
					pause(ctx, retryDelay)
					continue
				}
				work := context.WithoutCancel(ctx)
				if js == nil {
					work, span := tracer.Start(work, "processor.poll", trace.WithSpanKind(trace.SpanKindConsumer))
					start := time.Now()
					count, lastReceived, err := sourcedb.Poll(work, store, cfg.fetch)
					fenced := errors.Is(err, leasefence.ErrFenced)
					source.ready.Store(err == nil || fenced)
					if err != nil {
						db.commitFailed(err)
						if fenced {
							record(work, "fenced", 1)
						} else {
							span.RecordError(err)
							span.SetStatus(codes.Error, err.Error())
							record(work, "error", 1)
							slog.WarnContext(work, "Direct DB processor poll failed", "error", err)
						}
						span.End()
						pause(ctx, retryDelay)
					} else {
						source.lag.Store(receivedLag(time.Now(), lastReceived))
						if count > 0 {
							span.SetAttributes(attribute.Int("batch.events", count))
							record(work, "ok", 1)
							commit.Record(work, time.Since(start).Seconds())
						}
						span.End()
						if count == 0 {
							pause(ctx, idleDelay)
						}
					}
					continue
				}
				if consumer == nil {
					c, err := js.CreateOrUpdateConsumer(ctx, cfg.streams[i], cfg.consumerConfig(cfg.streams[i]))
					if err != nil {
						if consumerWarn.allow(time.Now(), err) {
							slog.WarnContext(work, "JetStream consumer setup failed", "stream", cfg.streams[i], "error", err)
						}
						source.ready.Store(false)
						pause(ctx, retryDelay)
						continue
					}
					consumer = c
				}
				// Never pull while fenced (PR #22): the fence check and canConsume must both allow it.
				if cfg.fence != nil {
					check, cancel := context.WithTimeout(ctx, 2*time.Second)
					fenceErr := cfg.fence.Check(check, pool)
					cancel()
					if fenceErr != nil {
						fenced := errors.Is(fenceErr, leasefence.ErrFenced)
						if fenced {
							db.commitFailed(fenceErr)
						} else {
							slog.WarnContext(work, "Write fence check failed", "stream", cfg.streams[i], "error", fenceErr)
						}
						source.ready.Store(fenced)
						pause(ctx, retryDelay)
						continue
					}
				}
				messages, err := consumer.Fetch(cfg.fetch, jetstream.FetchMaxWait(fetchWait))
				if err != nil {
					if fetchWarn.allow(time.Now(), err) {
						slog.WarnContext(work, "JetStream fetch failed", "stream", cfg.streams[i], "error", err)
					}
					consumer = nil
					source.ready.Store(false)
					pause(ctx, retryDelay)
					continue
				}
				source.ready.Store(true)
				var fetched []jetstream.Msg
				for message := range messages.Messages() {
					fetched = append(fetched, message)
				}
				if len(fetched) > 0 {
					work, span := startBatchSpan(work, tracer, cfg.streams[i], fetched)
					start := time.Now()
					duplicates, lastReceived, err := sourcejs.Process(work, store, fetched, cfg.maxDeliver, cfg.decodeLimit, cfg.ackWait/2,
						func() { record(work, "poison", 1) },
						func(n int) { record(work, "dead_letter", n) })
					if len(duplicates) > 0 {
						commit.Record(work, time.Since(start).Seconds())
						for _, duplicate := range duplicates {
							if duplicate {
								record(work, "duplicate", 1)
							} else {
								record(work, "ok", 1)
							}
						}
					}
					if !lastReceived.IsZero() {
						source.lag.Store(receivedLag(time.Now(), lastReceived))
					}
					if err != nil {
						if sourcejs.CommitFailed(err) {
							// Stop fetching until the health loop confirms the DB is writable again.
							db.commitFailed(err)
						}
						if errors.Is(err, leasefence.ErrFenced) {
							record(work, "fenced", sourcejs.FailedCount(err))
						} else {
							span.RecordError(err)
							span.SetStatus(codes.Error, err.Error())
							record(work, "error", sourcejs.FailedCount(err))
							slog.WarnContext(work, "JetStream processor batch failed", "stream", cfg.streams[i], "error", err)
						}
						span.End()
						pause(ctx, retryDelay)
						continue
					}
					span.End()
				} else {
					source.lag.Store(0)
				}
				if err := messages.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) {
					if fetchWarn.allow(time.Now(), err) {
						slog.WarnContext(work, "JetStream fetch failed", "stream", cfg.streams[i], "error", err)
					}
					consumer = nil
					source.ready.Store(false)
					pause(ctx, retryDelay)
				} else {
					if info, err := consumer.Info(ctx); err != nil {
						if ctx.Err() == nil {
							consumer = nil
							source.ready.Store(false)
							slog.WarnContext(work, "Consumer status unavailable", "stream", cfg.streams[i], "error", err)
							pause(ctx, retryDelay)
						}
						continue
					} else {
						updateSourceObservation(source, int64(info.NumPending)+int64(info.NumAckPending))
					}
					if len(fetched) == 0 {
						pause(ctx, idleDelay)
					}
				}
			}
		})
	}
	<-ctx.Done()
	slog.Info("processor stopping")
	probe.SetDraining()
	stopBy = time.Now().Add(cfg.ShutdownTimeout - time.Second)
	if !waitUntil(&workers, stopBy.Add(-workerStopMargin)) {
		slog.Warn("Processor workers still running at shutdown; in-flight commits end by transaction timeout")
	}
	return flushAtShutdown(stopBy.Add(-flushStopMargin), store.FlushLatest, store.PendingLatest)
}

const (
	workerStopMargin = 8 * time.Second
	flushStopMargin  = 2 * time.Second
	flushRetryMin    = 500 * time.Millisecond
	flushRetryMax    = 2 * time.Second
	warnInterval     = 30 * time.Second
)

// waitUntil waits for wg until deadline and reports whether it finished.
func waitUntil(wg *sync.WaitGroup, deadline time.Time) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// flushAtShutdown retries flush until deadline with 500ms, 1s, 2s (capped)
// pauses. A fenced store must not write, so ErrFenced stops at once.
func flushAtShutdown(deadline time.Time, flush func(context.Context) error, pending func() int) error {
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	delay := flushRetryMin
	for {
		err := flush(ctx)
		if err == nil || errors.Is(err, leasefence.ErrFenced) {
			return nil
		}
		if time.Until(deadline) <= delay {
			slog.ErrorContext(ctx, "Latest state not flushed at shutdown", "keys", pending(), "error", err)
			return err
		}
		slog.WarnContext(ctx, "Latest state flush failed at shutdown; retrying", "error", err)
		pause(ctx, delay)
		delay = min(2*delay, flushRetryMax)
	}
}

// dbHealth separates readiness (the DB answers) from the worker gate (the DB
// accepts this pod's writes).
type dbHealth struct {
	reachable, writable, fenced atomic.Bool
	maintenance                 time.Time // used only by check
	logged                      string    // last state logged; used only by check
}

// state names the gate state for transition logs.
func (h *dbHealth) state() string {
	switch {
	case !h.reachable.Load():
		return "unreachable"
	case h.writable.Load():
		return "ok"
	case h.fenced.Load():
		return "fenced"
	default:
		return "not_writable"
	}
}

// logTransition logs when the state differs from the last one logged, with the
// error that caused it. A steady state is silent.
func (h *dbHealth) logTransition(ctx context.Context, cause error) {
	state := h.state()
	if state == h.logged || ctx.Err() != nil {
		return
	}
	previous := h.logged
	h.logged = state
	if state == "ok" {
		slog.InfoContext(ctx, "Database health changed", "state", state, "previous", previous)
		return
	}
	attrs := []any{"state", state, "previous", previous}
	if cause != nil {
		attrs = append(attrs, "error", cause)
	}
	slog.WarnContext(ctx, "Database health changed", attrs...)
}

// check runs one health loop pass. Prepare runs every 10 minutes, and on
// every pass while fenced so the gate reopens once the fence lifts.
func (h *dbHealth) check(
	ctx context.Context,
	now time.Time,
	ping func(context.Context) error,
	primary func(context.Context) (bool, error),
	prepare func(context.Context) error,
) {
	var cause error
	defer func() { h.logTransition(ctx, cause) }()
	if err := ping(ctx); err != nil {
		cause = err
		h.reachable.Store(false)
		h.writable.Store(false)
		h.maintenance = time.Time{}
		return
	}
	h.reachable.Store(true)
	if ok, err := primary(ctx); err != nil || !ok {
		cause = err
		if err == nil {
			cause = errors.New("database is in recovery (not primary)")
		}
		h.writable.Store(false)
		return
	}
	if h.fenced.Load() || now.After(h.maintenance) {
		err := prepare(ctx)
		switch {
		case err == nil:
			h.fenced.Store(false)
			h.maintenance = now.Add(10 * time.Minute)
		case errors.Is(err, leasefence.ErrFenced):
			h.fenced.Store(true)
		default:
			cause = err
			h.writable.Store(false)
			h.maintenance = time.Time{}
			return
		}
	}
	h.writable.Store(!h.fenced.Load())
}

// commitFailed closes the worker gate until the next successful check.
func (h *dbHealth) commitFailed(err error) {
	if errors.Is(err, leasefence.ErrFenced) {
		h.fenced.Store(true)
	}
	h.writable.Store(false)
}

func canConsume(reachable, writable, assets, natsUp bool) bool {
	return reachable && writable && assets && natsUp
}

// standby reports a pod that is healthy but fenced from writing.
func standby(reachable, fenced, assets, natsUp bool) bool {
	return reachable && fenced && assets && natsUp
}

// warnThrottle limits a repeated error to one log line per warnInterval.
type warnThrottle struct {
	last time.Time
	msg  string
}

func (w *warnThrottle) allow(now time.Time, err error) bool {
	if msg := err.Error(); msg != w.msg || now.Sub(w.last) >= warnInterval {
		w.msg, w.last = msg, now
		return true
	}
	return false
}

const (
	fetchWait            = time.Second
	idleDelay            = 200 * time.Millisecond
	retryDelay           = time.Second
	assetRefreshInterval = time.Minute
)

func (cfg settings) consumerConfig(stream string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable: cfg.consumer, AckPolicy: jetstream.AckExplicitPolicy, AckWait: cfg.ackWait,
		MaxAckPending: cfg.maxPending, MaxDeliver: cfg.maxDeliver, FilterSubject: "jammy.raw." + stream,
	}
}

type natsHeaderCarrier nats.Header

func (c natsHeaderCarrier) Get(key string) string {
	if c == nil {
		return ""
	}
	if v := c[key]; len(v) > 0 {
		return v[0]
	}
	for k, v := range c {
		if strings.EqualFold(k, key) && len(v) > 0 {
			return v[0]
		}
	}
	return ""
}

func (c natsHeaderCarrier) Set(key, value string) {
	c[key] = []string{value}
}

func (c natsHeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

func tracePropagator() propagation.TextMapPropagator {
	if p := otel.GetTextMapPropagator(); len(p.Fields()) > 0 {
		return p
	}
	return propagation.TraceContext{}
}

func startBatchSpan(ctx context.Context, tracer trace.Tracer, stream string, messages []jetstream.Msg) (context.Context, trace.Span) {
	parent := ctx
	var links []trace.Link
	prop := tracePropagator()
	for _, msg := range messages {
		if msg == nil {
			continue
		}
		extracted := prop.Extract(ctx, natsHeaderCarrier(msg.Headers()))
		if sc := trace.SpanContextFromContext(extracted); sc.IsValid() {
			if len(messages) == 1 {
				parent = extracted
			} else {
				links = append(links, trace.Link{SpanContext: sc})
			}
		}
	}
	attrs := []attribute.KeyValue{
		attribute.String("messaging.system", "nats"),
		attribute.String("messaging.destination.name", stream),
		attribute.Int("messaging.batch.message_count", len(messages)),
	}
	if len(messages) == 1 && messages[0] != nil {
		if id := natsHeaderCarrier(messages[0].Headers()).Get("Nats-Msg-Id"); id != "" {
			attrs = append(attrs, attribute.String("batch_id", id))
		}
	}
	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attrs...),
	}
	if len(links) > 0 {
		opts = append(opts, trace.WithLinks(links...))
	}
	return tracer.Start(parent, "processor.commit", opts...)
}

func updateSourceObservation(source *observation, pending int64) {
	source.pending.Store(pending)
	if pending == 0 {
		source.lag.Store(0)
	}
}

// refreshAssetCache keeps ready once a load has succeeded: a failed refresh
// leaves the previous cache in use.
// The first failure is logged too (the pod is then not ready); repeats of the
// same error are throttled, and recovery is logged once.
func refreshAssetCache(ctx context.Context, ready *atomic.Bool, refresh func(context.Context) error, warn *warnThrottle) error {
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := refresh(check)
	switch {
	case err == nil:
		ready.Store(true)
		if warn.msg != "" {
			*warn = warnThrottle{}
			slog.InfoContext(ctx, "Asset cache refresh recovered")
		}
	case ctx.Err() != nil:
	case warn.allow(time.Now(), err):
		if ready.Load() {
			slog.WarnContext(ctx, "Asset cache refresh failed; using previous cache", "error", err)
		} else {
			slog.WarnContext(ctx, "Asset cache load failed; not ready", "error", err)
		}
	}
	return err
}

func checkDependencies(
	ctx context.Context,
	dbReachable, assetsReady bool,
	sources []observation,
	streams []string,
	natsConnected bool,
	streamCheck func(context.Context, string) error,
	dbPing func(context.Context) error,
) bool {
	if !dbReachable || !assetsReady {
		return false
	}
	for i := range sources {
		if !sources[i].ready.Load() {
			return false
		}
	}
	check, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if streamCheck != nil {
		if !natsConnected {
			return false
		}
		for _, stream := range streams {
			if err := streamCheck(check, stream); err != nil {
				return false
			}
		}
	}
	return dbPing(check) == nil
}

func receivedLag(now, received time.Time) int64 {
	if received.IsZero() {
		return 0
	}
	return max(0, int64(now.Sub(received)))
}

func pause(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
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

// Command dispatcher sends leader-fenced plant commands for accepted instructions.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/compliance"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/controlevents"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/dispatch"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/sqsdrain"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/dbx"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/natsx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	service = "dispatcher"
	// errorBackoff is the cycle delay after a dependency failure.
	errorBackoff = time.Second
	// maxInstructionsPerCycle bounds the instructions one cycle claims.
	maxInstructionsPerCycle = 100
	fenceCheckInterval      = 100 * time.Millisecond
)

type settings struct {
	config.Common
	gatewayURL       string
	commandTimeout   time.Duration
	cycleTimeout     time.Duration
	batchDispatch    bool
	statementTimeout time.Duration
	lockTimeout      time.Duration
	poll             time.Duration
	graceSeconds     int64
	maxAge           time.Duration
	allocationMode   string
	abnormalLookback time.Duration
	tolerance        string
	controlEvents    *relaySettings // nil when CONTROL_EVENTS_ENABLED is false
	lease            lease.Config
	liveness         time.Duration // 0 unless LEASE_MODE=dynamodb
	sqsURL           string
	sqsEndpoint      string
	sqsAuth          *hmacauth.Auth
}

// relaySettings configure the control event relay.
type relaySettings struct {
	stream   string
	maxAge   time.Duration
	maxBytes int64
	replicas int
}

// load validates every setting before any client is created. Order follows the
// Python service so the first missing variable reported stays the same.
func load() (settings, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return settings{}, err
	}
	cfg := settings{Common: common}
	if cfg.gatewayURL, err = config.Lookup("PLANT_GATEWAY_URL", ""); err != nil {
		return settings{}, err
	}
	if cfg.gatewayURL == "" {
		return settings{}, errors.New("PLANT_GATEWAY_URL is required")
	}
	if !lease.HTTPURL(cfg.gatewayURL) {
		return settings{}, errors.New("invalid PLANT_GATEWAY_URL")
	}
	if cfg.commandTimeout, err = seconds("COMMAND_TIMEOUT_SECONDS", "10", 1); err != nil {
		return settings{}, err
	}
	if cfg.poll, err = seconds("DISPATCH_POLL_SECONDS", "1", 1); err != nil {
		return settings{}, err
	}
	for _, item := range []struct {
		name, fallback string
		dest           *time.Duration
	}{
		{"DISPATCH_CYCLE_TIMEOUT_SECONDS", "60", &cfg.cycleTimeout},
		{"DISPATCH_DB_STATEMENT_TIMEOUT_SECONDS", "15", &cfg.statementTimeout},
		{"DISPATCH_DB_LOCK_TIMEOUT_SECONDS", "3", &cfg.lockTimeout},
	} {
		if *item.dest, err = seconds(item.name, item.fallback, 1); err != nil {
			return settings{}, err
		}
	}
	grace, err := seconds("COMPLIANCE_GRACE_SECONDS", "120", 0)
	if err != nil {
		return settings{}, err
	}
	cfg.graceSeconds = int64(grace / time.Second)
	maxAge, err := config.Lookup("ALLOCATION_STATE_MAX_AGE", config.AllocationStateMaxAge)
	if err != nil {
		return settings{}, err
	}
	if cfg.maxAge, err = config.ParseDuration("ALLOCATION_STATE_MAX_AGE", maxAge); err != nil {
		return settings{}, errors.New("invalid ALLOCATION_STATE_MAX_AGE")
	}
	if cfg.allocationMode, err = config.Lookup("ALLOCATION_MODE", dispatch.ModeProportional); err != nil {
		return settings{}, err
	}
	if cfg.allocationMode != dispatch.ModeProportional && cfg.allocationMode != dispatch.ModeRanking {
		return settings{}, errors.New("ALLOCATION_MODE must be proportional or ranking")
	}
	lookback, err := config.Lookup("RANKING_ABNORMAL_LOOKBACK", "15m")
	if err != nil {
		return settings{}, err
	}
	if cfg.abnormalLookback, err = config.ParseDuration("RANKING_ABNORMAL_LOOKBACK", lookback); err != nil {
		return settings{}, errors.New("invalid RANKING_ABNORMAL_LOOKBACK")
	}
	tolerance, err := config.Lookup("COMPLIANCE_TOLERANCE", "0.05")
	if err != nil {
		return settings{}, err
	}
	if cfg.tolerance, err = compliance.ParseTolerance(tolerance); err != nil {
		return settings{}, err
	}
	batch, err := config.Lookup("DISPATCH_BATCH_ENABLED", "false")
	if err != nil {
		return settings{}, err
	}
	if cfg.batchDispatch, err = config.ParseBool(batch); err != nil {
		return settings{}, errors.New("DISPATCH_BATCH_ENABLED must be true or false")
	}
	enabled, err := config.Lookup("CONTROL_EVENTS_ENABLED", "false")
	if err != nil {
		return settings{}, err
	}
	if on, err := config.ParseBool(enabled); err != nil {
		return settings{}, errors.New("CONTROL_EVENTS_ENABLED must be true or false")
	} else if on {
		if cfg.controlEvents, err = loadRelay(); err != nil {
			return settings{}, err
		}
	}
	if cfg.lease, err = lease.LoadConfig(); err != nil {
		return settings{}, err
	}
	if cfg.lease.Mode == "dynamodb" {
		if cfg.liveness, err = seconds("LEASE_LIVENESS_SECONDS", "20", 1); err != nil {
			return settings{}, err
		}
		// One slow attempt takes about 10s of AWS timeouts; a lower limit restarts healthy pods.
		// Deployments with a shorter lease TTL (tests) may go as low as that TTL.
		if floor := min(15*time.Second, cfg.lease.TTL); cfg.liveness < floor {
			return settings{}, fmt.Errorf("LEASE_LIVENESS_SECONDS must be at least %d", floor/time.Second)
		}
	}
	if cfg.sqsURL, err = config.Lookup("SQS_QUEUE_URL", ""); err != nil {
		return settings{}, err
	}
	if cfg.sqsEndpoint, err = config.Lookup("SQS_ENDPOINT", ""); err != nil {
		return settings{}, err
	}
	if cfg.sqsEndpoint != "" && !lease.HTTPURL(cfg.sqsEndpoint) {
		return settings{}, errors.New("invalid SQS_ENDPOINT")
	}
	if cfg.sqsURL != "" {
		// SQS ingestion verifies the command router's signature; no keys, no start.
		if cfg.sqsAuth, err = hmacauth.FromEnv(); err != nil {
			return settings{}, err
		}
	}
	return cfg, nil
}

// loadRelay validates the control event relay settings.
func loadRelay() (*relaySettings, error) {
	stream, err := config.Lookup("CONTROL_EVENTS_STREAM", "")
	if err != nil {
		return nil, err
	}
	if stream == "" {
		return nil, errors.New("CONTROL_EVENTS_STREAM is required")
	}
	if strings.ContainsAny(stream, ">*. /\\\t\r\n") {
		return nil, errors.New("invalid CONTROL_EVENTS_STREAM")
	}
	r := &relaySettings{stream: stream}
	maxAge, err := config.Lookup("CONTROL_EVENTS_MAX_AGE", "168h")
	if err != nil {
		return nil, err
	}
	if r.maxAge, err = config.ParseDuration("CONTROL_EVENTS_MAX_AGE", maxAge); err != nil {
		return nil, errors.New("invalid CONTROL_EVENTS_MAX_AGE")
	}
	if r.maxAge <= 0 {
		return nil, errors.New("CONTROL_EVENTS_MAX_AGE must be positive")
	}
	maxBytes, err := config.Lookup("CONTROL_EVENTS_MAX_BYTES", "1GiB")
	if err != nil {
		return nil, err
	}
	if r.maxBytes, err = config.ParseSize(maxBytes); err != nil || r.maxBytes <= 0 {
		return nil, errors.New("invalid CONTROL_EVENTS_MAX_BYTES")
	}
	natsURL, err := config.Lookup("NATS_URL", "")
	if err != nil {
		return nil, err
	}
	if natsURL == "" {
		return nil, errors.New("NATS_URL is required")
	}
	if err := natsx.ValidateURL(natsURL); err != nil {
		return nil, err
	}
	replicas, err := config.Lookup("CONTROL_EVENTS_REPLICAS", "1")
	if err != nil {
		return nil, err
	}
	rep, err := strconv.Atoi(replicas)
	if err != nil || rep < 1 || rep > 5 {
		return nil, errors.New("invalid CONTROL_EVENTS_REPLICAS")
	}
	r.replicas = rep
	// One connection holds the leader lock and the relay needs another.
	poolMax, err := config.Lookup("DB_POOL_MAX", "10")
	if err != nil {
		return nil, err
	}
	if n, err := strconv.Atoi(poolMax); err == nil && n < 2 {
		return nil, errors.New("DB_POOL_MAX must be at least 2")
	}
	return r, nil
}

// seconds reads a whole number of seconds that must be at least minimum.
func seconds(name, fallback string, minimum int64) (time.Duration, error) {
	value, err := config.Lookup(name, fallback)
	if err != nil {
		return 0, err
	}
	d, err := config.ParseDuration(name, value)
	if err != nil {
		return 0, fmt.Errorf("invalid %s", name)
	}
	if d < time.Duration(minimum)*time.Second {
		if minimum > 0 {
			return 0, fmt.Errorf("%s must be positive", name)
		}
		return 0, fmt.Errorf("invalid %s", name)
	}
	return d, nil
}

// loadAWS uses one attempt with a 5 s HTTP deadline, like the Python
// botocore settings (connect 2 s + read 3 s, total_max_attempts 1).
func loadAWS(ctx context.Context) (aws.Config, error) {
	return awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRetryMaxAttempts(1),
		awsconfig.WithHTTPClient(awshttp.NewBuildableClient().WithTimeout(5*time.Second)))
}

// newSQS builds the short-call SQS client and the long-poll receiver, whose
// HTTP timeout outlasts the 20 s receive wait.
func newSQS(awsCfg aws.Config, endpoint string) (*sqs.Client, *sqs.Client) {
	options := func(o *sqs.Options) {
		if endpoint != "" {
			o.BaseEndpoint = &endpoint
		}
	}
	receiverCfg := awsCfg.Copy()
	receiverCfg.HTTPClient = awshttp.NewBuildableClient().WithTimeout(sqsdrain.ReceiveTimeout)
	return sqs.NewFromConfig(awsCfg, options), sqs.NewFromConfig(receiverCfg, options)
}

func (cfg settings) poolConfig() (*pgxpool.Config, error) {
	pool, err := dbx.LoadConfig()
	if err != nil {
		return nil, err
	}
	pool.ConnConfig.RuntimeParams["statement_timeout"] = strconv.FormatInt(cfg.statementTimeout.Milliseconds(), 10)
	pool.ConnConfig.RuntimeParams["lock_timeout"] = strconv.FormatInt(cfg.lockTimeout.Milliseconds(), 10)
	pool.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `
			SET tcp_keepalives_idle = 10;
			SET tcp_keepalives_interval = 5;
			SET tcp_keepalives_count = 3;
			SET tcp_user_timeout = 15000`)
		return err
	}
	return pool, nil
}

func (cfg settings) run(ctx context.Context) error {
	if err := logx.Setup(service, cfg.Common); err != nil {
		return err
	}
	meter, shutdownObs, err := obs.Setup(service, cfg.Common)
	if err != nil {
		return err
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = shutdownObs(flush)
	}()
	poolConfig, err := cfg.poolConfig()
	if err != nil {
		return err
	}
	pool, err := dbx.OpenConfig(ctx, poolConfig)
	if err != nil {
		return err
	}
	defer pool.Close()

	ld := leader.New(pool, "dispatcher", cfg.InstanceID)
	siteLease := lease.Disabled()
	var awsCfg aws.Config
	if cfg.lease.Mode == "dynamodb" || cfg.sqsURL != "" {
		if awsCfg, err = loadAWS(ctx); err != nil {
			return err
		}
	}
	if cfg.lease.Mode == "dynamodb" {
		siteLease = lease.New(cfg.lease.NewTable(awsCfg), cfg.lease.Options)
	}
	dispatcher, err := dispatch.New(dispatch.Options{
		HTTP: &http.Client{}, GatewayURL: cfg.gatewayURL, Leader: ld, Lease: siteLease,
		CommandTimeout: cfg.commandTimeout, MaxAge: cfg.maxAge, SiteID: cfg.SiteID, Meter: meter,
		AllocationMode: cfg.allocationMode, AbnormalLookback: cfg.abnormalLookback,
		MinRemaining:  time.Duration(cfg.graceSeconds) * time.Second,
		ControlEvents: cfg.controlEvents != nil,
	})
	if err != nil {
		return err
	}
	var drain *sqsdrain.Drain
	if cfg.sqsURL != "" {
		client, receiver := newSQS(awsCfg, cfg.sqsEndpoint)
		if drain, err = sqsdrain.New(client, cfg.sqsURL, meter, sqsdrain.Options{
			Receiver: receiver, Auth: cfg.sqsAuth, ControlEvents: cfg.controlEvents != nil, SiteID: cfg.SiteID,
		}); err != nil {
			return err
		}
	}
	cycles, err := newLoop(ld, dispatcher, cfg, meter)
	if err != nil {
		return err
	}

	checks := map[string]func(context.Context) bool{"postgres": postgresReady(pool, ld), "lease": siteLease.Ready}
	if drain != nil {
		checks["sqs"] = drain.Ready
	}
	attempts := newAttempts(time.Now)
	probe := admin.New(cfg.AdminPort, checks)
	server, err := serveAdmin(cfg.AdminPort, probe, attempts.live(cfg.liveness))
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		probe.SetDraining()
		_ = server.Shutdown(stop)
	}()
	defer ld.Release(context.Background(), 0)

	// Work started before shutdown finishes on work, which ends shortly before
	// the lifecycle deadline forces the process down.
	work, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	var deadline *time.Timer
	var deadlineMu sync.Mutex
	stopWatch := context.AfterFunc(ctx, func() {
		probe.SetDraining()
		deadlineMu.Lock()
		deadline = time.AfterFunc(max(cfg.ShutdownTimeout-time.Second, 0), cancelWork)
		deadlineMu.Unlock()
	})
	defer func() {
		stopWatch()
		deadlineMu.Lock()
		if deadline != nil {
			deadline.Stop()
		}
		deadlineMu.Unlock()
	}()

	stopBackground := make(chan struct{})
	var wg sync.WaitGroup
	defer func() {
		close(stopBackground)
		wg.Wait()
	}()
	if siteLease.Enabled() {
		wg.Go(func() {
			renewLoop(work, stopBackground, cycles.renew, dispatcher, siteLease.RenewInterval()/2, attempts)
		})
		wg.Go(func() { fenceLoop(work, stopBackground, dispatcher) })
	}
	if drain != nil {
		// The 20 s long poll runs beside the dispatch loop so it never delays dispatch.
		// Shutdown cancels it at once; undeleted messages reappear after the visibility timeout.
		wg.Go(func() { drainLoop(ctx, ld, dispatcher, drain, cfg.poll) })
	}
	if cfg.controlEvents != nil {
		stopRelay, err := startRelay(ctx, &wg, pool, dispatcher, *cfg.controlEvents, meter)
		if err != nil {
			return err
		}
		defer stopRelay()
	}
	cycles.run(work, ctx)
	return nil
}

// serveAdmin binds the admin port and serves probe's endpoints in the
// background, answering /livez with live.
func serveAdmin(port int, probe *admin.Server, live func() bool) (*http.Server, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		if live() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	mux.Handle("/", probe)
	listener, err := net.Listen("tcp", ":"+strconv.Itoa(port))
	if err != nil {
		return nil, err
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("admin server stopped", "error", err)
		}
	}()
	return server, nil
}

// attempts records when the lease loop last began an attempt.
type attempts struct {
	now  func() time.Time
	last atomic.Int64 // UnixNano
}

func newAttempts(now func() time.Time) *attempts {
	a := &attempts{now: now}
	a.mark()
	return a
}

func (a *attempts) mark() { a.last.Store(a.now().UnixNano()) }

// live reports whether the last attempt began within limit; limit 0 is always live.
func (a *attempts) live(limit time.Duration) func() bool {
	return func() bool {
		return limit == 0 || a.now().Sub(time.Unix(0, a.last.Load())) <= limit
	}
}

type drainLeader interface {
	sqsdrain.Leader
	Generation() int64
}

type drainer interface {
	DrainOnce(ctx context.Context, l sqsdrain.Leader, active func(context.Context) lease.State) bool
}

// drainLoop drains SQS while this process leads under an active lease, until ctx ends.
func drainLoop(ctx context.Context, ld drainLeader, d interface {
	ActiveLease(context.Context) lease.State
}, drain drainer, interval time.Duration) {
	for ctx.Err() == nil {
		delay := time.Duration(0)
		if ld.Generation() == 0 || !d.ActiveLease(ctx).Active {
			delay = interval
		} else if !drain.DrainOnce(ctx, ld, d.ActiveLease) {
			delay = errorBackoff
		}
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}
}

// startRelay publishes control events while this process holds an active lease.
// NATS reconnects in the background, so an unreachable server never stops dispatch.
func startRelay(ctx context.Context, wg *sync.WaitGroup, pool *pgxpool.Pool, d *dispatch.Dispatcher,
	cfg relaySettings, meter metric.Meter) (func(), error) {
	conn, err := natsx.Connect()
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, err
	}
	relay := controlevents.NewRelay(pool, js, controlevents.RelayConfig{
		Stream: cfg.stream, MaxAge: cfg.maxAge, MaxBytes: cfg.maxBytes, Replicas: cfg.replicas,
		Active: func(ctx context.Context) (bool, error) { return d.ActiveLease(ctx).Active, nil },
	}, meter)
	wg.Go(func() { relay.Run(ctx) })
	return conn.Close, nil
}

// postgresReady checks PostgreSQL without waiting behind leader transactions.
// A pool of one connection is the leader's own while it leads, so the leader
// connection answers for it then.
func postgresReady(pool *pgxpool.Pool, ld *leader.Leader) func(context.Context) bool {
	return func(ctx context.Context) bool {
		if pool.Config().MaxConns > 1 {
			return poolReady(ctx, pool, 2*time.Second) == nil
		}
		if held, healthy := ld.Ping(ctx); held {
			return healthy
		}
		err := poolReady(ctx, pool, 500*time.Millisecond)
		if errors.Is(err, errAcquire) {
			held, healthy := ld.Ping(ctx)
			return held && healthy
		}
		return err == nil
	}
}

var errAcquire = errors.New("cannot acquire a pool connection")

func poolReady(ctx context.Context, pool *pgxpool.Pool, acquireTimeout time.Duration) error {
	acquireCtx, cancel := context.WithTimeout(ctx, acquireTimeout)
	conn, err := pool.Acquire(acquireCtx)
	cancel()
	if err != nil {
		return errors.Join(errAcquire, err)
	}
	defer conn.Release()
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '1s'"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "SELECT 1")
		return err
	})
}

func renewLoop(ctx context.Context, stop <-chan struct{}, requested <-chan struct{}, d *dispatch.Dispatcher,
	interval time.Duration, attempts *attempts) {
	for {
		delay := interval
		// Standby cycles and failed attempts count: /livez only catches a stalled loop.
		attempts.mark()
		if err := d.RenewLease(ctx); err != nil {
			slog.WarnContext(ctx, "Lease renewal failed", "error_type", fmt.Sprintf("%T", err), "error", err)
			delay = errorBackoff
		}
		timer := time.NewTimer(delay)
		select {
		case <-stop:
			timer.Stop()
			return
		case <-requested:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func fenceLoop(ctx context.Context, stop <-chan struct{}, d *dispatch.Dispatcher) {
	ticker := time.NewTicker(fenceCheckInterval)
	defer ticker.Stop()
	for {
		if err := d.FenceIfStale(ctx); err != nil {
			slog.WarnContext(ctx, "Fence publication failed", "error_type", fmt.Sprintf("%T", err), "error", err)
		}
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
	}
}

type cycleLeader interface {
	Generation() int64
	TryAcquire(ctx context.Context) (int64, bool, error)
	Release(ctx context.Context, generation int64)
	IsHeld(ctx context.Context) bool
	Tx(ctx context.Context, fn func(leader.DB) error) error
}

type cycleDispatcher interface {
	ActiveLease(ctx context.Context) lease.State
	DispatchNext(ctx, stop, gateway context.Context, seen []string) (string, error)
	DispatchBatch(ctx, stop, gateway context.Context, limit int) error
	PendingStats(context.Context) (int64, float64, error)
	Expire(ctx context.Context) error
	RefreshRanking(ctx context.Context) error
}

type loop struct {
	leader        cycleLeader
	dispatcher    cycleDispatcher
	compliance    func(context.Context, leader.DB) (compliance.Verdicts, error)
	verdicts      metric.Int64Counter
	pending       metric.Int64Gauge
	oldest        metric.Float64Gauge
	renew         chan struct{}
	poll          time.Duration
	cycleTimeout  time.Duration
	batchDispatch bool
	isLeader      metric.Int64Gauge
	leaseActive   metric.Int64Gauge
	cycleErrors   metric.Int64Counter
	transitions   metric.Int64Counter
	reported      int64 // leader generation last logged; 0 when not leader
}

// stageError names the cycle step that failed.
type stageError struct {
	stage string
	err   error
}

func (e *stageError) Error() string { return e.err.Error() }
func (e *stageError) Unwrap() error { return e.err }

func atStage(stage string, err error) error { return &stageError{stage: stage, err: err} }

// Stages whose failure always drops leadership: the leader state itself is in doubt.
const (
	stageAcquire  = "acquire"
	stageDispatch = "dispatch"
)

func newLoop(ld cycleLeader, d cycleDispatcher, cfg settings, meter metric.Meter) (*loop, error) {
	isLeader, err := meter.Int64Gauge("jammy_dispatcher_is_leader")
	if err != nil {
		return nil, err
	}
	leaseActive, err := meter.Int64Gauge("jammy_dispatcher_lease_active")
	if err != nil {
		return nil, err
	}
	cycleErrors, err := meter.Int64Counter("jammy_dispatcher_cycle_errors")
	if err != nil {
		return nil, err
	}
	transitions, err := meter.Int64Counter("jammy_dispatcher_leader_transitions")
	if err != nil {
		return nil, err
	}
	verdicts, err := meter.Int64Counter("jammy_dispatcher_compliance")
	if err != nil {
		return nil, err
	}
	// Series exist before the first verdict, so rate() and absent() work from startup.
	for _, result := range []string{"met", "not_met", "no_data"} {
		verdicts.Add(context.Background(), 0, metric.WithAttributes(attribute.String("result", result)))
	}
	pending, err := meter.Int64Gauge("jammy_dispatcher_pending_instructions")
	if err != nil {
		return nil, err
	}
	oldest, err := meter.Float64Gauge("jammy_dispatcher_oldest_pending_seconds")
	if err != nil {
		return nil, err
	}
	l := &loop{
		leader: ld, dispatcher: d, renew: make(chan struct{}, 1), poll: cfg.poll, cycleTimeout: cfg.cycleTimeout, batchDispatch: cfg.batchDispatch,
		isLeader: isLeader, leaseActive: leaseActive, cycleErrors: cycleErrors, transitions: transitions,
		verdicts: verdicts, pending: pending, oldest: oldest,
		compliance: func(ctx context.Context, tx leader.DB) (compliance.Verdicts, error) {
			return compliance.Check(ctx, tx, cfg.graceSeconds, cfg.tolerance)
		},
	}
	return l, nil
}

// run repeats cycles until stop is done. Each cycle's work uses work.
func (l *loop) run(work, stop context.Context) {
	for stop.Err() == nil {
		delay := l.cycle(work, stop)
		timer := time.NewTimer(delay)
		select {
		case <-stop.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

// cycle runs one leader cycle and returns the delay before the next one.
// Gauges change only at the end so scrapes never see a mid-cycle zero.
func (l *loop) cycle(work, stop context.Context) time.Duration {
	delay := l.poll
	isLeader, leaseActive := false, false
	err := func() error {
		db, cancel := context.WithTimeout(work, l.cycleTimeout)
		defer cancel()
		previous := l.leader.Generation()
		l.observe(work, previous)
		generation, ok, err := l.leader.TryAcquire(db)
		if err != nil {
			return atStage(stageAcquire, err)
		}
		if !ok {
			l.observe(work, l.leader.Generation())
			return nil
		}
		l.observe(work, generation)
		isLeader = true
		if generation != previous {
			select {
			case l.renew <- struct{}{}:
			default:
			}
		}
		leaseActive = l.dispatcher.ActiveLease(db).Active && stop.Err() == nil
		if !leaseActive {
			return nil
		}
		if err := l.dispatch(db, stop, work); err != nil {
			return atStage(stageDispatch, err)
		}
		// A long dispatch is not a failure: the rest of the cycle gets a new bound.
		if db.Err() != nil {
			db, cancel = context.WithTimeout(work, l.cycleTimeout)
			defer cancel()
		}
		leaseActive = l.dispatcher.ActiveLease(db).Active
		if !leaseActive {
			return nil
		}
		if err := l.dispatcher.Expire(db); err != nil {
			return atStage("expire", err)
		}
		count, oldest, err := l.dispatcher.PendingStats(db)
		if err != nil {
			return atStage("pending", err)
		}
		l.pending.Record(work, count)
		l.oldest.Record(work, oldest)
		if err := l.dispatcher.RefreshRanking(db); err != nil {
			return atStage("ranking", err)
		}
		var recorded compliance.Verdicts
		if err := l.leader.Tx(db, func(tx leader.DB) (err error) {
			recorded, err = l.compliance(db, tx)
			return err
		}); err != nil {
			return atStage("compliance", err)
		}
		for result, n := range map[string]int64{"met": recorded.Met, "not_met": recorded.NotMet, "no_data": recorded.NoData} {
			if n > 0 {
				l.verdicts.Add(work, n, metric.WithAttributes(attribute.String("result", result)))
			}
		}
		return nil
	}()
	if err != nil {
		stage := "unknown"
		if se := (*stageError)(nil); errors.As(err, &se) {
			stage = se.stage
		}
		l.cycleErrors.Add(work, 1, metric.WithAttributes(attribute.String("stage", stage)))
		slog.WarnContext(work, "Dispatch cycle failed", "stage", stage,
			"error_type", fmt.Sprintf("%T", err), "error", err)
		// Only a failure of the leader state itself drops leadership. A failing
		// Expire, ranking or compliance step keeps it, or leadership flaps each cycle.
		if stage == stageAcquire || stage == stageDispatch ||
			errors.Is(err, leader.ErrNotLeader) || !l.leader.IsHeld(work) {
			isLeader, leaseActive = false, false
			l.leader.Release(work, 0)
		}
		delay = errorBackoff
	}
	l.observe(work, l.leader.Generation())
	l.isLeader.Record(work, boolGauge(isLeader))
	l.leaseActive.Record(work, boolGauge(leaseActive))
	if !isLeader || !leaseActive {
		l.pending.Record(work, 0)
		l.oldest.Record(work, 0)
	}
	return delay
}

// observe logs and counts a change of the held leader generation, 0 meaning none.
func (l *loop) observe(ctx context.Context, generation int64) {
	if generation == l.reported {
		return
	}
	if l.reported != 0 {
		slog.InfoContext(ctx, "Leader lost", "generation", l.reported)
		l.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", "lost")))
	}
	if generation != 0 {
		slog.InfoContext(ctx, "Leader acquired", "generation", generation)
		l.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", "acquired")))
	}
	l.reported = generation
}

func boolGauge(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func main() {
	cfg, err := load()
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	lifecycle.Run(cfg.run, cfg.ShutdownTimeout)
}

func (l *loop) dispatch(db, stop, work context.Context) error {
	if l.batchDispatch {
		return l.dispatcher.DispatchBatch(db, stop, work, maxInstructionsPerCycle)
	}

	seen := make([]string, 0, maxInstructionsPerCycle)
	for range maxInstructionsPerCycle {
		if db.Err() != nil || stop.Err() != nil {
			break
		}
		id, err := l.dispatcher.DispatchNext(db, stop, work, seen)
		if err != nil {
			return err
		}
		if id == "" {
			break
		}
		seen = append(seen, id)
	}
	return nil
}

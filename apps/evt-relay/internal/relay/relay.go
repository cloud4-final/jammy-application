// Package relay runs the poll loops: read a batch, publish it, then advance
// the cursor.
package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/cursor"
	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/envelope"
	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/publish"
	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/source"
	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/tables"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
)

// Config holds the relay settings.
type Config struct {
	Name, Site, StartMode string
	Tables                []tables.Spec
	BatchSize             int
	Lookback              time.Duration
	PollInterval          time.Duration // instruction and sequence classes
	StatusInterval        time.Duration // status class
	PrepareRetry          time.Duration // stream re-check while not prepared
	BatchTimeout          time.Duration // bound for one batch, also after shutdown starts
}

type Relay struct {
	cfg   Config
	db    *pgxpool.Pool
	pub   *publish.Publisher
	epoch string

	published   metric.Int64Counter
	errorsTotal metric.Int64Counter
	duration    metric.Float64Histogram

	mu      sync.Mutex
	lag     map[string]int64
	success map[string]int64
	failing map[string]bool

	// afterPublish runs after the acks and before the cursor update (tests).
	afterPublish func() error
}

// New registers metrics and reads db_epoch.
func New(ctx context.Context, cfg Config, db *pgxpool.Pool, pub *publish.Publisher, meter metric.Meter) (*Relay, error) {
	r := &Relay{cfg: cfg, db: db, pub: pub, lag: map[string]int64{}, success: map[string]int64{}, failing: map[string]bool{}}
	var e1, e2, e3, e4, e5 error
	r.published, e1 = meter.Int64Counter("jammy_evt_relay_published")
	r.errorsTotal, e2 = meter.Int64Counter("jammy_evt_relay_poll_errors")
	r.duration, e3 = meter.Float64Histogram("jammy_evt_relay_poll_duration", metric.WithUnit("s"))
	lag, e4 := meter.Int64ObservableGauge("jammy_evt_relay_xid_lag")
	last, e5 := meter.Int64ObservableGauge("jammy_evt_relay_last_success_unixtime")
	if err := errors.Join(e1, e2, e3, e4, e5); err != nil {
		return nil, err
	}
	if _, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		for table, v := range r.lag {
			o.ObserveInt64(lag, v, metric.WithAttributes(attribute.String("table", table)))
		}
		for table, v := range r.success {
			o.ObserveInt64(last, v, metric.WithAttributes(attribute.String("table", table)))
		}
		return nil
	}, lag, last); err != nil {
		return nil, err
	}
	err := db.QueryRow(ctx, "SELECT system_identifier::text FROM pg_control_system()").Scan(&r.epoch)
	if err != nil {
		return nil, fmt.Errorf("read db_epoch: %w", err)
	}
	return r, nil
}

// Run prepares cursors and streams, then polls until ctx is canceled. It
// returns nil on cancellation and an error when a stream has the wrong subject.
func (r *Relay) Run(ctx context.Context) error {
	start := "0"
	if r.cfg.StartMode == "now" {
		frontier, err := cursor.Frontier(ctx, r.db)
		if err != nil {
			return err
		}
		start = frontier
	}
	for _, spec := range r.cfg.Tables {
		c, err := cursor.Load(ctx, r.db, r.cfg.Name, spec.Name, start)
		if err != nil {
			return fmt.Errorf("cursor %s: %w", spec.Name, err)
		}
		slog.Info("evt relay cursor", "table", spec.Name, "xid", c.Xid)
	}
	if err := r.prepare(ctx); errors.Is(err, publish.ErrSubjectMismatch) {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	var main, status []tables.Spec
	for _, spec := range r.cfg.Tables {
		if spec.Class == tables.Status {
			status = append(status, spec)
		} else {
			main = append(main, spec)
		}
	}
	for _, loop := range []struct {
		specs    []tables.Spec
		interval time.Duration
	}{{main, r.cfg.PollInterval}, {status, r.cfg.StatusInterval}} {
		if len(loop.specs) == 0 {
			continue
		}
		wg.Go(func() { r.loop(ctx, loop.specs, loop.interval) })
	}
	wg.Go(func() {
		if err := r.prepareLoop(ctx); err != nil {
			errs <- err
			cancel()
		}
	})
	wg.Wait()
	close(errs)
	return <-errs
}

func (r *Relay) prepare(ctx context.Context) error {
	err := r.pub.Prepare(ctx)
	if err != nil && ctx.Err() == nil {
		r.errorsTotal.Add(ctx, 1, metric.WithAttributes(attribute.String("table", ""), attribute.String("stage", "prepare")))
		slog.Warn("evt streams not ready", "error", err)
	}
	if err == nil {
		slog.Info("evt streams ready", "site", r.cfg.Site)
	}
	return err
}

// prepareLoop retries Prepare until it succeeds. A subject mismatch is fatal.
func (r *Relay) prepareLoop(ctx context.Context) error {
	for !r.pub.Prepared() {
		if !sleep(ctx, r.cfg.PrepareRetry) {
			return nil
		}
		if err := r.prepare(ctx); errors.Is(err, publish.ErrSubjectMismatch) {
			return err
		}
	}
	return nil
}

func (r *Relay) loop(ctx context.Context, specs []tables.Spec, interval time.Duration) {
	for {
		if r.pub.Prepared() {
			for _, spec := range specs {
				if ctx.Err() != nil {
					return
				}
				if _, err := r.Poll(ctx, spec); err != nil && !errors.Is(err, context.Canceled) {
					slog.Warn("evt relay poll failed", "table", spec.Name, "error", err)
				}
			}
		}
		if !sleep(ctx, interval) {
			return
		}
	}
}

// Poll publishes one batch of spec and advances its cursor. A batch started
// before ctx is canceled still finishes within BatchTimeout.
func (r *Relay) Poll(ctx context.Context, spec tables.Spec) (int, error) {
	parent := ctx
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.BatchTimeout)
	defer cancel()
	table := attribute.String("table", spec.Name)
	fail := func(stage string, err error) (int, error) {
		r.errorsTotal.Add(ctx, 1, metric.WithAttributes(table, attribute.String("stage", stage)))
		r.mu.Lock()
		r.failing[spec.Name] = true
		r.mu.Unlock()
		return 0, err
	}
	began := time.Now()
	defer func() { r.duration.Record(ctx, time.Since(began).Seconds(), metric.WithAttributes(table)) }()

	c, err := cursor.Load(ctx, r.db, r.cfg.Name, spec.Name, "0")
	if err != nil {
		return fail("cursor", err)
	}
	batch, err := source.Read(ctx, r.db, spec, c, r.cfg.BatchSize, r.cfg.Lookback)
	if err != nil {
		return fail("read", err)
	}
	captured := time.Now()
	msgs := make([]*nats.Msg, 0, len(batch.Rows))
	subject := tables.Subject(spec.Class, r.cfg.Site)
	for _, row := range batch.Rows {
		msg, err := envelope.Message(subject, envelope.Event{
			Site: r.cfg.Site, Class: spec.Class, Table: spec.Name,
			KeyCols: spec.Key, RowCols: spec.Row, KeyText: row.Key,
			SrcXid: row.Xid, DBEpoch: r.epoch, CapturedAt: captured, Row: row.JSON,
		})
		if err != nil {
			return fail("publish", err)
		}
		otel.GetTextMapPropagator().Inject(parent, propagation.HeaderCarrier(msg.Header))
		msgs = append(msgs, msg)
	}
	duplicates, err := r.pub.Publish(ctx, msgs)
	if err != nil {
		return fail("publish", err)
	}
	r.published.Add(ctx, int64(len(msgs)-duplicates), metric.WithAttributes(table, attribute.String("duplicate", "false")))
	r.published.Add(ctx, int64(duplicates), metric.WithAttributes(table, attribute.String("duplicate", "true")))
	if r.afterPublish != nil {
		if err := r.afterPublish(); err != nil {
			return fail("cursor", err)
		}
	}
	next := batch.Next(r.cfg.BatchSize)
	if err := cursor.Advance(ctx, r.db, r.cfg.Name, spec.Name, next); err != nil {
		return fail("cursor", err)
	}
	r.observe(spec.Name, batch.Xmax, next.Xid)
	r.mu.Lock()
	recovered := r.failing[spec.Name]
	delete(r.failing, spec.Name)
	r.mu.Unlock()
	if recovered {
		slog.Info("evt relay poll recovered", "table", spec.Name, "xid", next.Xid)
	}
	return len(msgs), nil
}

func (r *Relay) observe(table, xmax, last string) {
	high, err1 := strconv.ParseInt(xmax, 10, 64)
	low, err2 := strconv.ParseInt(last, 10, 64)
	r.mu.Lock()
	defer r.mu.Unlock()
	if err1 == nil && err2 == nil {
		r.lag[table] = high - low
	}
	r.success[table] = time.Now().Unix()
}

func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

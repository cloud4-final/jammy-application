package controlevents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	// BatchSize is the most rows one RunOnce publishes.
	BatchSize = 100
	// PurgeInterval separates deletes of rows published over Retention ago.
	PurgeInterval = 10 * time.Minute
	Retention     = 7 * 24 * time.Hour
	// Interval is the Run loop delay when no more rows are waiting.
	Interval = time.Second
	// PublishTimeout bounds each JetStream publish.
	PublishTimeout = 2 * time.Second
	// DuplicateWindow is the stream's Nats-Msg-Id de-duplication window.
	DuplicateWindow = 120 * time.Second
)

// prepareTimeout bounds EnsureStream in Run (Python CONNECT_TIMEOUT_SECONDS).
var prepareTimeout = 5 * time.Second

// ActiveLease reports whether this dispatcher may publish now: it holds the
// leader lock and, when a site lease is configured, an unfenced lease.
type ActiveLease func(context.Context) (bool, error)

type RelayConfig struct {
	// Stream is CONTROL_EVENTS_STREAM; subjects are jammy.control.<Stream>.<event_type>.
	Stream string
	// MaxAge is CONTROL_EVENTS_MAX_AGE.
	MaxAge time.Duration
	// MaxBytes is CONTROL_EVENTS_MAX_BYTES.
	MaxBytes int64
	// Replicas is CONTROL_EVENTS_REPLICAS when creating a missing stream (defaults to 1).
	Replicas int
	Active   ActiveLease
}

// Relay publishes committed outbox rows in seq order and marks them published.
type Relay struct {
	pool    *pgxpool.Pool
	js      jetstream.JetStream
	cfg     RelayConfig
	counter metric.Int64Counter
	backlog metric.Int64Gauge

	now     func() time.Time
	mark    func(context.Context, []int64) error
	purge   func(context.Context) error
	purgeAt time.Time
}

// NewRelay builds a relay. js may come from a connection that is still
// reconnecting (natsx.Connect): RunOnce then refreshes the backlog gauge and
// fails, and Run counts the error and retries.
func NewRelay(pool *pgxpool.Pool, js jetstream.JetStream, cfg RelayConfig, meter metric.Meter) *Relay {
	// Instrument errors leave a usable no-op instrument.
	counter, _ := meter.Int64Counter("jammy_dispatcher_control_events")
	backlog, _ := meter.Int64Gauge("jammy_dispatcher_control_events_backlog")
	r := &Relay{pool: pool, js: js, cfg: cfg, counter: counter, backlog: backlog, now: time.Now}
	r.mark = r.markPublished
	r.purge = r.Purge
	r.purgeAt = r.now()
	return r
}

// EnsureStream creates the stream when missing and leaves an existing stream's
// retention and replication settings untouched.
func (r *Relay) EnsureStream(ctx context.Context) error {
	replicas := r.cfg.Replicas
	if replicas <= 0 {
		replicas = 1
	}
	desired := jetstream.StreamConfig{
		Name:        r.cfg.Stream,
		Subjects:    []string{"jammy.control." + r.cfg.Stream + ".>"},
		MaxAge:      r.cfg.MaxAge,
		MaxBytes:    r.cfg.MaxBytes,
		Discard:     jetstream.DiscardNew,
		Storage:     jetstream.FileStorage,
		Compression: jetstream.NoCompression,
		Replicas:    replicas,
		Duplicates:  DuplicateWindow,
	}
	stream, err := r.js.Stream(ctx, desired.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		_, err = r.js.CreateStream(ctx, desired)
		if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			return nil
		}
		return err
	}
	if err != nil {
		return err
	}
	actual := stream.CachedInfo().Config
	subject := desired.Subjects[0]
	if !slices.Contains(actual.Subjects, subject) {
		return fmt.Errorf("existing stream %s does not capture subject %s", desired.Name, subject)
	}
	var fields, have, want []string
	differs := func(field string, a, d any) {
		if a != d {
			fields = append(fields, field)
			have = append(have, fmt.Sprint(a))
			want = append(want, fmt.Sprint(d))
		}
	}
	differs("replicas", actual.Replicas, desired.Replicas)
	differs("max_bytes", actual.MaxBytes, desired.MaxBytes)
	differs("max_age", actual.MaxAge, desired.MaxAge)
	differs("discard", actual.Discard, desired.Discard)
	if len(fields) > 0 {
		slog.WarnContext(ctx, "Control events stream config differs from desired; not modified", "stream", desired.Name,
			"field", strings.Join(fields, ","), "actual", strings.Join(have, ","), "desired", strings.Join(want, ","))
	}
	return nil
}

// RunOnce publishes one batch while the lease stays active and returns how
// many rows it published and marked.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	published, _, err := r.publishOnce(ctx)
	return published, err
}

func (r *Relay) refreshBacklog(ctx context.Context) error {
	var count int64
	err := r.pool.QueryRow(ctx,
		"SELECT count(*) FROM jammy.control_events WHERE published_at IS NULL").Scan(&count)
	if err != nil {
		return err
	}
	r.backlog.Record(ctx, count)
	return nil
}

type envelope struct {
	SchemaVersion int             `json:"schema_version"`
	EventID       string          `json:"event_id"`
	Seq           int64           `json:"seq"`
	EventType     string          `json:"event_type"`
	SiteID        string          `json:"site_id"`
	OccurredAt    string          `json:"occurred_at"`
	InstructionID *string         `json:"instruction_id"`
	Generation    *int64          `json:"generation"`
	Epoch         *int64          `json:"epoch"`
	Data          json.RawMessage `json:"data"`
}

// publishOnce reports how many rows it published and whether more may be waiting.
func (r *Relay) publishOnce(ctx context.Context) (int, bool, error) {
	if err := r.refreshBacklog(ctx); err != nil {
		return 0, false, err
	}
	if active, err := r.cfg.Active(ctx); err != nil || !active {
		return 0, false, err
	}
	if !r.now().Before(r.purgeAt) {
		// Housekeeping must not block publishing: log, and retry at the next interval.
		if err := r.purge(ctx); err != nil {
			slog.WarnContext(ctx, "control event purge failed", "error", err)
		}
		r.purgeAt = r.now().Add(PurgeInterval)
	}

	rows, err := r.pool.Query(ctx, `
        SELECT event_id::text, seq, event_type, site_id,
               jammy.rfc3339_ms(occurred_at) AS occurred_at,
               instruction_id, generation, epoch, data
        FROM jammy.control_events
        WHERE published_at IS NULL ORDER BY seq LIMIT $1
        `, BatchSize)
	if err != nil {
		return 0, false, err
	}
	batch, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (envelope, error) {
		e := envelope{SchemaVersion: 1}
		var data []byte
		err := row.Scan(&e.EventID, &e.Seq, &e.EventType, &e.SiteID, &e.OccurredAt,
			&e.InstructionID, &e.Generation, &e.Epoch, &data)
		e.Data = data
		return e, err
	})
	if err != nil {
		return 0, false, err
	}

	var published []int64
	more, err := r.publish(ctx, batch, &published)
	// Rows acknowledged before a failure must not wait for the whole batch.
	if len(published) > 0 {
		if markErr := r.mark(ctx, published); markErr != nil {
			return 0, false, errors.Join(err, markErr)
		}
		r.counter.Add(ctx, int64(len(published)), metric.WithAttributes(attribute.String("result", "published")))
	}
	return len(published), more, err
}

func (r *Relay) publish(ctx context.Context, batch []envelope, published *[]int64) (bool, error) {
	for _, e := range batch {
		if active, err := r.cfg.Active(ctx); err != nil || !active {
			return false, err
		}
		var body bytes.Buffer
		enc := json.NewEncoder(&body)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(e); err != nil {
			return false, err
		}
		msg := nats.NewMsg("jammy.control." + r.cfg.Stream + "." + e.EventType)
		msg.Data = bytes.TrimSuffix(body.Bytes(), []byte("\n"))
		msg.Header.Set("Nats-Msg-Id", e.EventID)
		msg.Header.Set("Content-Type", "application/json")
		msg.Header.Set("Jammy-Event-Type", e.EventType)
		pubCtx, cancel := context.WithTimeout(ctx, PublishTimeout)
		_, err := r.js.PublishMsg(pubCtx, msg, jetstream.WithExpectStream(r.cfg.Stream))
		cancel()
		if err != nil {
			return false, err
		}
		*published = append(*published, e.Seq)
	}
	return len(batch) == BatchSize, nil
}

func (r *Relay) markPublished(ctx context.Context, seqs []int64) error {
	_, err := r.pool.Exec(ctx,
		"UPDATE jammy.control_events SET published_at = now() WHERE seq = ANY($1)", seqs)
	return err
}

// Purge deletes rows published more than seven days ago.
func (r *Relay) Purge(ctx context.Context) error {
	_, err := r.pool.Exec(ctx,
		"DELETE FROM jammy.control_events WHERE published_at < now() - interval '7 days'")
	return err
}

// Run relays until ctx ends, retrying every failure so that NATS never stops
// dispatching. Rows stay in the outbox until a publish succeeds.
func (r *Relay) Run(ctx context.Context) {
	prepared := false
	for ctx.Err() == nil {
		delay := Interval
		err := func() error {
			if !prepared {
				// Keep backlog and error metrics live while NATS is down.
				if err := r.refreshBacklog(ctx); err != nil {
					return err
				}
				prepareCtx, cancel := context.WithTimeout(ctx, prepareTimeout)
				defer cancel()
				if err := r.EnsureStream(prepareCtx); err != nil {
					return err
				}
				prepared = true
			}
			_, more, err := r.publishOnce(ctx)
			if more {
				delay = 0
			}
			return err
		}()
		if err != nil && ctx.Err() == nil {
			prepared = false
			r.counter.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "error")))
			slog.WarnContext(ctx, "control event relay failed", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
	}
}

// Package publish writes closed-minute tenant summaries to S3 as JSON objects.
package publish

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	uploadTimeout  = 5 * time.Second
	queryTimeout   = 10 * time.Second
	awsBacklog     = 60
	acquireTimeout = 2 * time.Second
	uploadWorkers  = 8
)

const loadSQL = `
SELECT a.tenant_id, a.asset_id, s.count, s.sum / s.count AS avg_kw, s.min AS min_kw, s.max AS max_kw
FROM jammy.summary_1m s
JOIN jammy.assets a ON a.asset_id = s.routing_key AND a.profile = s.profile
WHERE s.minute = $1 AND s.count > 0
ORDER BY a.tenant_id, a.asset_id`

// Store is the subset of *s3.Client the publisher uses.
type Store interface {
	PutObject(ctx context.Context, in *s3.PutObjectInput, opts ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	HeadBucket(ctx context.Context, in *s3.HeadBucketInput, opts ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
}

// Querier runs the summary query. PoolQuerier adapts a pgx pool.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// PoolQuerier acquires a pooled connection within two seconds, like the
// Python pool.connection(timeout=2), and releases it when the rows close.
type PoolQuerier struct{ Pool *pgxpool.Pool }

func (q PoolQuerier) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	acquireCtx, cancel := context.WithTimeout(ctx, acquireTimeout)
	conn, err := q.Pool.Acquire(acquireCtx)
	cancel()
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(ctx, sql, args...)
	if err != nil {
		conn.Release()
		return nil, err
	}
	return &releasingRows{Rows: rows, conn: conn}, nil
}

type releasingRows struct {
	pgx.Rows
	conn *pgxpool.Conn
	once sync.Once
}

func (r *releasingRows) Close() {
	r.Rows.Close()
	r.once.Do(r.conn.Release)
}

type AssetSummary struct {
	AssetID string  `json:"asset_id"`
	Count   int64   `json:"count"`
	AvgKW   float64 `json:"avg_kw"`
	MinKW   float64 `json:"min_kw"`
	MaxKW   float64 `json:"max_kw"`
}

type TenantView struct {
	TenantID    string         `json:"tenant_id"`
	Minute      string         `json:"minute"`
	Assets      []AssetSummary `json:"assets"`
	GeneratedAt string         `json:"generated_at"`
}

type Publisher struct {
	db            Querier
	store         Store
	bucket        string
	prefix        string
	counter       metric.Int64Counter
	uploadTimeout time.Duration
	queryTimeout  time.Duration
	retryMinute   *time.Time
	LastMinute    *time.Time
	aws           *AWSTarget
	awsPending    []closedMinute
	lastPublished atomic.Int64 // unix seconds of the last minute written, 0 before the first
}

type closedMinute struct {
	minute  time.Time
	tenants []TenantView
}

// New joins the S3 prefix and the portal prefix, skipping empty parts.
func New(db Querier, store Store, bucket, s3Prefix, portalPrefix string, counter metric.Int64Counter) *Publisher {
	var parts []string
	for _, part := range []string{strings.Trim(s3Prefix, "/"), strings.Trim(portalPrefix, "/")} {
		if part != "" {
			parts = append(parts, part)
		}
	}
	return &Publisher{
		db: db, store: store, bucket: bucket, prefix: strings.Join(parts, "/"),
		counter: counter, uploadTimeout: uploadTimeout, queryTimeout: queryTimeout,
	}
}

func (p *Publisher) WithAWS(target *AWSTarget) { p.aws = target }

// InitCounters adds 0 to every result so each series exists before its first event.
func (p *Publisher) InitCounters(ctx context.Context) {
	for _, result := range []string{"ok", "skipped", "error"} {
		p.counter.Add(ctx, 0, metric.WithAttributes(attribute.String("result", result)))
	}
}

// ObserveLastMinute registers the gauge holding the unix time of the last
// published minute. It reports nothing before the first publication.
func (p *Publisher) ObserveLastMinute(meter metric.Meter) error {
	_, err := meter.Int64ObservableGauge("jammy_portal_publish_last_minute_seconds",
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			if last := p.lastPublished.Load(); last > 0 {
				o.Observe(last)
			}
			return nil
		}))
	return err
}

// Prefix returns the joined object key prefix.
func (p *Publisher) Prefix() string { return p.prefix }

// Last returns the last minute published or skipped successfully.
func (p *Publisher) Last() *time.Time { return p.LastMinute }

// LastClosedMinute returns the last minute that closed at least settleDelay
// before now.
func LastClosedMinute(now time.Time) time.Time {
	return now.UTC().Add(-settleDelay).Truncate(time.Minute).Add(-time.Minute)
}

// PublishOnce publishes one minute and returns "ok", "skipped" or "error".
// After an error the same minute is retried; otherwise missed minutes are
// processed in order.
func (p *Publisher) PublishOnce(ctx context.Context, now time.Time) string {
	now = now.UTC()
	minute := LastClosedMinute(now)
	if p.retryMinute != nil {
		minute = *p.retryMinute
	} else if p.LastMinute != nil {
		last := *p.LastMinute
		if minute.Before(last) {
			minute = last
		}
		if next := last.Add(time.Minute); minute.After(next) {
			minute = next
		}
	}

	result := "ok"
	loadCtx, cancel := context.WithTimeout(ctx, p.queryTimeout)
	tenants, err := loadMinute(loadCtx, p.db, minute, now)
	cancel()
	if err == nil && len(tenants) > 0 {
		if p.bucket != "" {
			err = p.upload(ctx, tenants, minute)
		}
		switch {
		case p.aws == nil:
		case p.bucket == "":
			var awsResult string
			awsResult, err = p.queueAWS(ctx, closedMinute{minute, tenants})
			if awsResult != "" {
				result = awsResult
			}
		default:
			_, _ = p.queueAWS(ctx, closedMinute{minute, tenants})
		}
	}
	switch {
	case err != nil:
		p.retryMinute = &minute
		slog.WarnContext(ctx, "portal publication failed", "minute", isoformat(minute), "error", err, "error_type", fmt.Sprintf("%T", err))
		result = "error"
	default:
		p.retryMinute = nil
		p.LastMinute = &minute
		if len(tenants) == 0 {
			result = "skipped"
			slog.InfoContext(ctx, "portal minute skipped", "minute", isoformat(minute), "reason", "no summary rows")
		} else if result == "ok" {
			p.lastPublished.Store(minute.Unix())
			slog.InfoContext(ctx, "portal minute published", "minute", isoformat(minute),
				"tenants", len(tenants), "objects", 2*len(tenants))
		}
	}
	p.counter.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(attribute.String("result", result)))
	return result
}

func (p *Publisher) publishAWS(ctx context.Context, next closedMinute) (string, error) {
	result, err := p.aws.upload(ctx, next.tenants, next.minute)
	p.aws.counter.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(attribute.String("result", result)))
	if err != nil {
		slog.WarnContext(ctx, "AWS portal publication failed", "minute", isoformat(next.minute), "error", err)
	}
	return result, err
}

func (p *Publisher) queueAWS(ctx context.Context, next closedMinute) (result string, err error) {
	if n := len(p.awsPending); n > 0 && p.awsPending[n-1].minute.Equal(next.minute) {
		p.awsPending[n-1] = next
	} else {
		p.awsPending = append(p.awsPending, next)
	}
	p.awsPending = p.awsPending[max(len(p.awsPending)-awsBacklog, 0):]
	ctx, cancel := context.WithTimeout(ctx, awsUploadTimeout)
	defer cancel()
	blocked := map[string]bool{}
	remaining := p.awsPending[:0]
	for i, pending := range p.awsPending {
		var send, held []TenantView
		for _, tenant := range pending.tenants {
			if blocked[tenant.TenantID] {
				held = append(held, tenant)
			} else {
				send = append(send, tenant)
			}
		}
		newest := i == len(p.awsPending)-1
		if ctx.Err() != nil {
			p.awsPending = append(remaining, p.awsPending[i:]...)
			return "error", ctx.Err()
		}
		if len(send) > 0 {
			sent, sendErr := p.publishAWS(ctx, closedMinute{pending.minute, send})
			var partial *tenantErrors
			switch {
			case errors.As(sendErr, &partial):
				for _, tenant := range send {
					if partial.failed[tenant.TenantID] {
						blocked[tenant.TenantID] = true
						held = append(held, tenant)
					}
				}
				if newest && len(held) == len(pending.tenants) {
					err = sendErr
				}
			case sendErr != nil:
				p.awsPending = append(remaining, p.awsPending[i:]...)
				return sent, sendErr
			case newest:
				result = sent
			}
		}
		if len(held) > 0 {
			if newest {
				result = "error"
			}
			remaining = append(remaining, closedMinute{pending.minute, held})
		}
	}
	p.awsPending = remaining
	return result, err
}

func loadMinute(ctx context.Context, db Querier, minute, now time.Time) ([]TenantView, error) {
	rows, err := db.Query(ctx, loadSQL, minute)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tenants []TenantView
	for rows.Next() {
		var tenant string
		var asset AssetSummary
		if err := rows.Scan(&tenant, &asset.AssetID, &asset.Count, &asset.AvgKW, &asset.MinKW, &asset.MaxKW); err != nil {
			return nil, err
		}
		if len(tenants) == 0 || tenants[len(tenants)-1].TenantID != tenant {
			tenants = append(tenants, TenantView{
				TenantID: tenant, Minute: isoformat(minute), GeneratedAt: isoformat(now),
			})
		}
		last := &tenants[len(tenants)-1]
		last.Assets = append(last.Assets, asset)
	}
	return tenants, rows.Err()
}

type object struct {
	key  string
	body []byte
}

// upload writes every minute object first and every latest.json second, so a
// failed first phase leaves all latest.json objects unchanged.
func (p *Publisher) upload(ctx context.Context, tenants []TenantView, minute time.Time) error {
	suffix := minute.UTC().Format("200601021504")
	minutes := make([]object, 0, len(tenants))
	latest := make([]object, 0, len(tenants))
	for _, tenant := range tenants {
		body, err := encode(tenant)
		if err != nil {
			return err
		}
		base := tenant.TenantID
		if p.prefix != "" {
			base = p.prefix + "/" + tenant.TenantID
		}
		minutes = append(minutes, object{base + "/1m/" + suffix + ".json", body})
		latest = append(latest, object{base + "/latest.json", body})
	}
	if err := p.put(ctx, minutes); err != nil {
		return err
	}
	return p.put(ctx, latest)
}

func (p *Publisher) put(ctx context.Context, objects []object) error {
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	slots := make(chan struct{}, uploadWorkers)
	for _, obj := range objects {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			putCtx, cancel := context.WithTimeout(ctx, p.uploadTimeout)
			defer cancel()
			_, err := p.store.PutObject(putCtx, &s3.PutObjectInput{
				Bucket:      aws.String(p.bucket),
				Key:         aws.String(obj.key),
				Body:        bytes.NewReader(obj.body),
				ContentType: aws.String("application/json"),
			})
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return firstErr
}

func encode(view any) ([]byte, error) {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(view); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// isoformat matches Python datetime.isoformat() for UTC times.
func isoformat(t time.Time) string {
	t = t.UTC().Truncate(time.Microsecond)
	if t.Nanosecond() == 0 {
		return t.Format("2006-01-02T15:04:05+00:00")
	}
	return t.Format("2006-01-02T15:04:05.000000+00:00")
}

// S3Ready returns a readiness check that is bounded by the admin context.
func S3Ready(store Store, bucket string) func(context.Context) bool {
	return func(ctx context.Context) bool {
		_, err := store.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
		return err == nil
	}
}

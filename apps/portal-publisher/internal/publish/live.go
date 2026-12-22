package publish

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	liveObject     = "_live/now.json.gz"
	liveStaleAfter = 15 * time.Second
	liveTimeout    = 4 * time.Second
)

const liveSQL = `
SELECT a.tenant_id, a.asset_id, s.primary_value, s.event_time
FROM jammy.assets a
JOIN jammy.latest_state s ON s.routing_key = a.asset_id AND s.profile = a.profile
ORDER BY a.tenant_id, a.asset_id`

type liveView struct {
	Epoch     int64                     `json:"epoch"`
	AsOf      time.Time                 `json:"as_of"`
	Tenants   map[string][][]any        `json:"tenants"`
	Minute    string                    `json:"minute"`
	Summaries map[string][]AssetSummary `json:"summaries"`
}

type Live struct {
	db     Querier
	target *AWSTarget
}

func NewLive(db Querier, target *AWSTarget) *Live { return &Live{db: db, target: target} }

func (l *Live) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if _, err := l.PublishOnce(ctx, time.Now()); err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "portal live publication failed", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

func (l *Live) PublishOnce(ctx context.Context, now time.Time) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, liveTimeout)
	defer cancel()
	a := l.target
	if err := a.connect(ctx); err != nil {
		return "error", err
	}
	epoch, err := a.epoch(ctx)
	if err != nil {
		return "error", err
	}
	if epoch == 0 {
		return "skipped", nil
	}
	view := liveView{Epoch: epoch, AsOf: now.UTC().Truncate(time.Millisecond)}
	if view.Tenants, err = l.load(ctx, view.AsOf); err != nil {
		return "error", err
	}
	minute := LastClosedMinute(now)
	summaries, err := loadMinute(ctx, l.db, minute, now)
	if err != nil {
		return "error", err
	}
	view.Minute, view.Summaries = isoformat(minute), map[string][]AssetSummary{}
	for _, tenant := range summaries {
		view.Summaries[tenant.TenantID] = tenant.Assets
	}
	body, err := compress(view)
	if err != nil {
		return "error", err
	}
	key := liveObject
	if a.prefix != "" {
		key = a.prefix + "/" + key
	}
	for range 4 {
		etag, previous, err := a.readLive(ctx, key)
		if err != nil {
			return "error", err
		}
		if view.Epoch < previous.Epoch || (view.Epoch == previous.Epoch && !view.AsOf.After(previous.AsOf)) {
			return "skipped", nil
		}
		if current, err := a.epoch(ctx); err != nil {
			return "error", err
		} else if current != view.Epoch {
			return "skipped", nil
		}
		in := &s3.PutObjectInput{Bucket: aws.String(a.bucket), Key: aws.String(key), Body: bytes.NewReader(body),
			ContentType: aws.String("application/gzip"), IfMatch: etag}
		if etag == nil {
			in.IfNoneMatch = aws.String("*")
		}
		_, err = a.store.PutObject(ctx, in)
		switch {
		case err == nil:
			return "ok", nil
		case awsStatus(err, 409, "ConditionalRequestConflict"), awsStatus(err, 412, "PreconditionFailed"):
			continue
		default:
			return "error", err
		}
	}
	return "error", errors.New("portal live conditional write exhausted retries")
}

func (l *Live) load(ctx context.Context, asOf time.Time) (map[string][][]any, error) {
	rows, err := l.db.Query(ctx, liveSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tenants := map[string][][]any{}
	for rows.Next() {
		var tenant, asset string
		var kw float64
		var at time.Time
		if err := rows.Scan(&tenant, &asset, &kw, &at); err != nil {
			return nil, err
		}
		entry := []any{asset, math.Round(kw*100) / 100}
		if asOf.Sub(at) > liveStaleAfter {
			entry = append(entry, 1)
		}
		tenants[tenant] = append(tenants[tenant], entry)
	}
	return tenants, rows.Err()
}

func (a *AWSTarget) readLive(ctx context.Context, key string) (*string, liveView, error) {
	var view liveView
	out, err := a.store.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(a.bucket), Key: aws.String(key)})
	if awsStatus(err, 404, "NoSuchKey") {
		return nil, view, nil
	}
	if err != nil {
		return nil, view, err
	}
	defer func() { _ = out.Body.Close() }()
	reader, err := gzip.NewReader(out.Body)
	if err != nil {
		return nil, view, err
	}
	data, err := io.ReadAll(reader)
	if err == nil {
		err = json.Unmarshal(data, &view)
	}
	return out.ETag, view, err
}

func compress(view any) ([]byte, error) {
	data, err := encode(view)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	writer := gzip.NewWriter(&buf)
	if _, err := writer.Write(data); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

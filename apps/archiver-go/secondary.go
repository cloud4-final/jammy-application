package main

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/sourcejs"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	secondaryAckWait        = time.Minute
	secondaryRequestTimeout = 5 * time.Second
	secondaryUploadTimeout  = 30 * time.Minute
)

var errReplicaContent = errors.New("archive replica checksum or size differs")

type secondaryUploader struct {
	config        secondarySettings
	primary       pq.S3
	target        *s3.Client
	prefix, stage string
	js            jetstream.JetStream
	stream        jetstream.Stream
	consumer      jetstream.Consumer
	cache         archiveCache

	state              atomic.Pointer[jetstream.StreamState]
	uploads, cacheHits metric.Int64Counter
	duration           metric.Float64Histogram
	registration       metric.Registration
}

func (cfg settings) startSecondary(ctx context.Context, js jetstream.JetStream, primary pq.S3, meter metric.Meter) (*secondaryUploader, error) {
	c := *cfg.secondary
	client, err := c.client(ctx)
	if err != nil {
		return nil, fmt.Errorf("configure secondary S3 client: %w", err)
	}
	spec := jetstream.StreamConfig{
		Name: c.stream, Subjects: []string{c.subject}, Storage: jetstream.FileStorage,
		Retention: jetstream.LimitsPolicy, Discard: jetstream.DiscardNew,
		Replicas: 3, MaxBytes: c.maxBytes,
	}
	// Never downgrade an existing R3 stream during a cluster outage.
	existing, err := js.Stream(ctx, c.stream)
	if err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, err
	}
	stream, err := js.CreateOrUpdateStream(ctx, spec)
	var api *jetstream.APIError
	if err != nil && (existing == nil || existing.CachedInfo().Config.Replicas == 1) && errors.As(err, &api) &&
		(api.ErrorCode == 10074 || (api.ErrorCode == 10005 && len(js.Conn().Servers()) < 3)) {
		spec.Replicas = 1
		stream, err = js.CreateOrUpdateStream(ctx, spec)
	}
	if err != nil {
		return nil, fmt.Errorf("configure secondary stream %s: %w", c.stream, err)
	}
	consumer, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "archive-secondary", FilterSubject: c.subject,
		AckPolicy: jetstream.AckExplicitPolicy, AckWait: secondaryAckWait, MaxDeliver: -1,
	})
	if err != nil {
		return nil, fmt.Errorf("configure secondary consumer: %w", err)
	}
	u := &secondaryUploader{
		config: c, primary: primary, target: client, prefix: cfg.s3Prefix, stage: cfg.stage,
		js: js, stream: stream, consumer: consumer,
		cache: archiveCache{limit: c.cacheBytes, entries: make(map[pq.ReplicaObject]*list.Element)},
	}
	u.state.Store(&stream.CachedInfo().State)
	if err := u.registerMetrics(meter); err != nil {
		return nil, err
	}
	return u, nil
}

func (u *secondaryUploader) registerMetrics(meter metric.Meter) error {
	uploads, e1 := meter.Int64Counter("jammy_archiver_secondary_uploads")
	hits, e2 := meter.Int64Counter("jammy_archiver_secondary_cache_hits")
	duration, e3 := meter.Float64Histogram("jammy_archiver_secondary_upload", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60))
	messages, e4 := meter.Int64ObservableGauge("jammy_archiver_secondary_backlog_messages")
	size, e5 := meter.Int64ObservableGauge("jammy_archiver_secondary_backlog_bytes")
	age, e6 := meter.Float64ObservableGauge("jammy_archiver_secondary_oldest_age", metric.WithUnit("s"))
	if err := errors.Join(e1, e2, e3, e4, e5, e6); err != nil {
		return err
	}
	u.uploads, u.cacheHits, u.duration = uploads, hits, duration
	// Export zero series at start so alerts see the first increase.
	for _, result := range []string{"ok", "retry", "failed", "skipped"} {
		uploads.Add(context.Background(), 0, metric.WithAttributes(attribute.String("result", result)))
	}
	hits.Add(context.Background(), 0)
	labels := metric.WithAttributes(attribute.String("stream_name", u.config.stream))
	registration, err := meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		state := u.state.Load()
		var seconds float64
		if state.Msgs > 0 {
			seconds = max(0, time.Since(state.FirstTime).Seconds())
		}
		observer.ObserveInt64(messages, int64(state.Msgs), labels)
		observer.ObserveInt64(size, int64(state.Bytes), labels)
		observer.ObserveFloat64(age, seconds, labels)
		return nil
	}, messages, size, age)
	u.registration = registration
	return err
}

func (u *secondaryUploader) Enqueue(ctx context.Context, object pq.ReplicaObject, data io.ReaderAt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if object.PrimaryETag == "" {
		head, err := u.head(ctx, object.Key)
		if err != nil {
			return err
		}
		object.PrimaryETag = aws.ToString(head.ETag)
	}
	if err := u.cache.put(object, data); err != nil {
		slog.WarnContext(ctx, "Secondary archive cache read failed", "key", object.Key, "error", err)
	}
	payload, err := json.Marshal(object)
	if err != nil {
		return err
	}
	work, cancel := context.WithTimeout(ctx, secondaryRequestTimeout)
	defer cancel()
	id := sha256.Sum256([]byte(object.Key + "\x00" + object.SHA256))
	_, err = u.js.Publish(work, u.config.subject, payload, jetstream.WithMsgID(hex.EncodeToString(id[:])),
		jetstream.WithExpectStream(u.config.stream))
	if err != nil {
		return fmt.Errorf("publish secondary archive handoff: %w", err)
	}
	return nil
}

func (u *secondaryUploader) EnqueueRecovered(ctx context.Context, key, digest string) error {
	out, err := u.head(ctx, key)
	if err != nil {
		return err
	}
	return u.Enqueue(ctx, pq.ReplicaObject{Key: key, Size: aws.ToInt64(out.ContentLength), SHA256: digest, PrimaryETag: aws.ToString(out.ETag)}, nil)
}

func (u *secondaryUploader) head(ctx context.Context, key string) (*s3.HeadObjectOutput, error) {
	out, err := u.primary.Client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &u.primary.Bucket, Key: &key})
	if err != nil {
		return nil, fmt.Errorf("look up primary archive for secondary handoff: %w", err)
	}
	return out, nil
}

func (u *secondaryUploader) run(ctx context.Context) {
	var workers sync.WaitGroup
	for range u.config.concurrency {
		workers.Go(func() {
			for ctx.Err() == nil {
				msg, err := u.consumer.Next(jetstream.FetchMaxWait(time.Second))
				if err == nil {
					u.process(ctx, msg)
					continue
				}
				if ctx.Err() == nil && !errors.Is(err, jetstream.ErrNoMessages) && !errors.Is(err, nats.ErrTimeout) {
					slog.WarnContext(ctx, "Secondary archive pull failed", "stream", u.config.stream, "error", err)
					pause(ctx, time.Second)
				}
			}
		})
	}
	for ctx.Err() == nil {
		work, cancel := context.WithTimeout(ctx, secondaryRequestTimeout)
		err := u.refresh(work)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "Secondary archive backlog refresh failed", "stream", u.config.stream, "error", err)
		}
		pause(ctx, 5*time.Second)
	}
	workers.Wait()
}

func (u *secondaryUploader) refresh(ctx context.Context) error {
	info, err := u.stream.Info(ctx)
	if err != nil {
		return err
	}
	u.state.Store(&info.State)
	if info.State.Msgs == 0 {
		return nil
	}
	consumer, err := u.consumer.Info(ctx)
	if err != nil {
		return err
	}
	if floor := consumer.AckFloor.Stream; info.State.FirstSeq <= floor {
		// Limits retention keeps settled messages. Reclaim the acknowledged
		// prefix, including a crash after ACK or a successful TERM.
		return u.stream.Purge(ctx, jetstream.WithPurgeSequence(floor+1))
	}
	return nil
}

func (u *secondaryUploader) process(ctx context.Context, msg jetstream.Msg) {
	meta, err := msg.Metadata()
	if err != nil {
		slog.ErrorContext(ctx, "Invalid secondary archive delivery metadata", "error", err)
		return
	}
	var object pq.ReplicaObject
	result := "ok"
	err = json.Unmarshal(msg.Data(), &object)
	_, digestErr := hex.DecodeString(object.SHA256)
	if err != nil || digestErr != nil || len(object.SHA256) != sha256.Size*2 ||
		object.Size <= 0 || object.Size == math.MaxInt64 || object.Key == u.prefix || !strings.HasPrefix(object.Key, u.prefix) {
		err = fmt.Errorf("%w: invalid handoff record", errReplicaContent)
	} else {
		start := time.Now()
		work, cancel := context.WithTimeout(ctx, secondaryUploadTimeout)
		var heartbeat sync.WaitGroup
		heartbeat.Go(func() { sourcejs.KeepAckDeadline(work, []jetstream.Msg{msg}, secondaryAckWait) })
		result, err = u.upload(work, object)
		cancel()
		heartbeat.Wait()
		u.duration.Record(ctx, time.Since(start).Seconds())
	}
	if ctx.Err() != nil {
		return
	}
	var terminal bool
	if err != nil {
		result, terminal = replicaFailure(err)
	}
	switch {
	case err == nil:
		ack, cancel := context.WithTimeout(ctx, secondaryRequestTimeout)
		defer cancel()
		if err := msg.DoubleAck(ack); err != nil {
			slog.WarnContext(ctx, "Secondary archive ack failed", "key", object.Key, "error", err)
			return
		}
		if err := u.stream.DeleteMsg(ack, meta.Sequence.Stream); err != nil && !errors.Is(err, jetstream.ErrMsgNotFound) {
			slog.WarnContext(ctx, "Secondary archive backlog cleanup failed", "key", object.Key, "error", err)
		}
	case terminal:
		slog.ErrorContext(ctx, "Secondary archive permanently failed", "key", object.Key, "error", err)
		if err := msg.TermWithReason("permanent_archive_secondary_error"); err != nil {
			slog.WarnContext(ctx, "Secondary archive terminate failed", "key", object.Key, "error", err)
		}
	default:
		slog.WarnContext(ctx, "Secondary archive will retry", "key", object.Key, "result", result, "error", err)
		if err := msg.NakWithDelay(sourcejs.ArchiveNakDelay(meta.NumDelivered)); err != nil {
			slog.WarnContext(ctx, "Secondary archive nak failed", "key", object.Key, "error", err)
		}
	}
	u.uploads.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (u *secondaryUploader) upload(ctx context.Context, object pq.ReplicaObject) (string, error) {
	var data io.ReadSeeker
	if cached := u.cache.get(object); cached != nil {
		u.cacheHits.Add(ctx, 1)
		data = bytes.NewReader(cached)
	} else {
		file, err := u.download(ctx, object)
		if err != nil {
			return "", err
		}
		defer func() { _ = file.Close(); _ = os.Remove(file.Name()) }()
		data = file
	}
	key := u.config.prefix + strings.TrimPrefix(object.Key, u.prefix)
	_, err := u.target.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &u.config.bucket, Key: &key, Body: data, ContentLength: &object.Size,
		ContentType: aws.String("application/vnd.apache.parquet"), StorageClass: u.config.storageClass,
		IfNoneMatch: aws.String("*"), Metadata: map[string]string{"sha256": object.SHA256},
	}, pq.SignWithoutPayloadHash)
	if httpStatus(err) != http.StatusPreconditionFailed {
		return "ok", err
	}
	existing, err := u.target.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &u.config.bucket, Key: &key})
	if err != nil {
		return "", err
	}
	if aws.ToInt64(existing.ContentLength) != object.Size || existing.Metadata["sha256"] != object.SHA256 {
		return "", fmt.Errorf("%w: secondary object already exists with different content", errReplicaContent)
	}
	return "skipped", nil
}

func (u *secondaryUploader) download(ctx context.Context, object pq.ReplicaObject) (_ *os.File, err error) {
	body, err := u.primary.Get(ctx, object.Key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = body.Close() }()
	file, err := os.CreateTemp(u.stage, "jammy-replica-*.parquet")
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = file.Close()
			_ = os.Remove(file.Name())
		}
	}()
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(file, hash), io.LimitReader(body, object.Size+1))
	if err != nil {
		return nil, err
	}
	if size != object.Size || hex.EncodeToString(hash.Sum(nil)) != object.SHA256 {
		return nil, fmt.Errorf("%w: primary object changed since enqueue (etag %q)", errReplicaContent, object.PrimaryETag)
	}
	_, err = file.Seek(0, io.SeekStart)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func httpStatus(err error) int {
	var response *smithyhttp.ResponseError
	if errors.As(err, &response) {
		return response.HTTPStatusCode()
	}
	return 0
}

// replicaFailure returns the metric result of a failed copy and whether the
// entry is terminated. Only an error that no retry can fix is terminal.
// Credential and bucket errors count as failed so that they alert, and are
// still retried.
func replicaFailure(err error) (string, bool) {
	if errors.Is(err, errReplicaContent) {
		return "failed", true
	}
	if credentialRefreshFailed(err) {
		return "failed", false
	}
	var api smithy.APIError
	if httpStatus(err) == http.StatusBadRequest && errors.As(err, &api) {
		// A bad session token or a wrong region is fixed in the configuration.
		switch api.ErrorCode() {
		case "InvalidToken", "AuthorizationHeaderMalformed":
			return "failed", false
		}
	}
	switch sourcejs.RetryReason(err) {
	case "auth", "bucket":
		return "failed", false
	}
	if httpStatus(err) != http.StatusConflict && sourcejs.PermanentError(err) {
		return "failed", true
	}
	return "retry", false
}

// credentialRefreshFailed reports an STS error, which says nothing about the
// object even when its status is 400.
func credentialRefreshFailed(err error) bool {
	for ; err != nil; err = errors.Unwrap(err) {
		if operation, ok := err.(*smithy.OperationError); ok && operation.Service() == "STS" {
			return true
		}
	}
	return false
}

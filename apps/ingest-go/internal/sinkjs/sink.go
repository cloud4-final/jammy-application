package sinkjs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cloud4-final/jammy-application/apps/ingest-go/internal/server"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/klauspost/compress/zstd"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/proto"
)

const protobuf = "application/x-protobuf"

// quarantineBudget bounds the time spent waiting for quarantine acks in one request.
const quarantineBudget = 5 * time.Second

// A raw publish is retried within the publish retry total (PUBLISH_RETRY_TOTAL)
// while the stream has no responder or an attempt times out, as during a
// JetStream leader election. Retries reuse Nats-Msg-Id, so a stored attempt is
// deduplicated by the stream.
const (
	publishAttemptTimeout = time.Second
	publishRetryWait      = 250 * time.Millisecond
)

type Sink struct {
	js                  jetstream.JetStream
	connected           func() bool
	raw                 jetstream.StreamConfig
	rejected            jetstream.StreamConfig
	failures            metric.Int64Counter
	publishRetries      metric.Int64Counter
	publishUnconfirmed  metric.Int64Counter
	interestCheckErrors metric.Int64Counter
	encoder             *zstd.Encoder
	publishRetryTotal   time.Duration
	lastRawReady        atomic.Bool
}

func New(
	js jetstream.JetStream, connected func() bool, name string, maxAge time.Duration, maxBytes int64,
	quarantineAge time.Duration, quarantineBytes int64, replicas, quarantineReplicas int,
	retention jetstream.RetentionPolicy, discard jetstream.DiscardPolicy, publishRetryTotal time.Duration, meter metric.Meter,
) (*Sink, error) {
	raw := streamConfig(name, "jammy.raw."+name, maxAge, maxBytes, replicas)
	raw.Retention, raw.Discard = retention, discard
	rejected := streamConfig("quarantine-"+name, "jammy.quarantine."+name, quarantineAge, quarantineBytes, quarantineReplicas)
	failures, err := meter.Int64Counter("jammy_ingest_quarantine_failures")
	interestCheckErrors, checkErr := meter.Int64Counter("jammy_ingest_interest_check_errors")
	publishRetries, retriesErr := meter.Int64Counter("jammy_ingest_publish_retries")
	publishUnconfirmed, unconfirmedErr := meter.Int64Counter("jammy_ingest_publish_unconfirmed")
	// Shared for the process lifetime; EncodeAll is safe for concurrent use.
	encoder, encoderErr := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(1)))
	if err == nil && retriesErr == nil && unconfirmedErr == nil {
		// Counters appear on first use only. Add 0 so dashboards see every series from startup.
		for _, reason := range server.RejectReasons {
			failures.Add(context.Background(), 0, metric.WithAttributes(attribute.String("reason", reason)))
		}
		for _, reason := range []string{"no_responders", "timeout"} {
			publishRetries.Add(context.Background(), 0, metric.WithAttributes(attribute.String("reason", reason)))
		}
		publishUnconfirmed.Add(context.Background(), 0)
	}
	return &Sink{
		js: js, connected: connected, raw: raw, rejected: rejected,
		failures: failures, publishRetries: publishRetries, publishUnconfirmed: publishUnconfirmed,
		interestCheckErrors: interestCheckErrors,
		encoder:             encoder, publishRetryTotal: publishRetryTotal,
	}, errors.Join(err, checkErr, retriesErr, unconfirmedErr, encoderErr)
}

func streamConfig(name, subject string, maxAge time.Duration, maxBytes int64, replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name: name, Subjects: []string{subject}, MaxAge: maxAge, MaxBytes: maxBytes,
		Retention: jetstream.LimitsPolicy, Discard: jetstream.DiscardNew, Storage: jetstream.FileStorage,
		Compression: jetstream.NoCompression, Replicas: replicas, Duplicates: 2 * time.Minute,
	}
}

// Prepare creates missing Limits streams and never modifies existing streams.
// Interest streams require owner provisioning. Quarantine failures are logged
// and counted in jammy_ingest_quarantine_failures. A batch whose events were all
// rejected fails unless every quarantine write is acknowledged.
func (s *Sink) Prepare(ctx context.Context) error {
	if !s.connected() {
		return errors.New("NATS unavailable")
	}
	if err := s.ensure(ctx, s.raw); err != nil {
		if isDefinitiveCheckError(err) {
			s.lastRawReady.Store(false)
		}
		return fmt.Errorf("stream %s: %w", s.raw.Name, err)
	}
	s.lastRawReady.Store(true)
	if err := s.ensure(ctx, s.rejected); err != nil {
		slog.WarnContext(ctx, "Quarantine stream prepare failed", "stream", s.rejected.Name, "error", err)
	}
	return nil
}

func (s *Sink) ensure(ctx context.Context, cfg jetstream.StreamConfig) error {
	stream, err := s.js.Stream(ctx, cfg.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		if cfg.Retention == jetstream.InterestPolicy {
			return fmt.Errorf("owner must provision the Interest stream and its archiver and processor durables before ingest can publish: %w", jetstream.ErrStreamNotFound)
		}
		_, err = s.js.CreateStream(ctx, cfg)
		if !errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			return err
		}
		stream, err = s.js.Stream(ctx, cfg.Name)
	}
	if err != nil {
		return err
	}
	actual := stream.CachedInfo().Config
	for _, subject := range cfg.Subjects {
		if !slices.Contains(actual.Subjects, subject) {
			return fmt.Errorf("existing stream does not capture subject %s", subject)
		}
	}
	var fields, have, want []string
	differs := func(field string, a, d any) {
		if a != d {
			fields = append(fields, field)
			have = append(have, fmt.Sprint(a))
			want = append(want, fmt.Sprint(d))
		}
	}
	differs("replicas", actual.Replicas, cfg.Replicas)
	differs("max_bytes", actual.MaxBytes, cfg.MaxBytes)
	differs("max_age", actual.MaxAge, cfg.MaxAge)
	differs("discard", actual.Discard, cfg.Discard)
	differs("retention", actual.Retention, cfg.Retention)
	if len(fields) > 0 {
		slog.WarnContext(ctx, "Stream config differs from desired; not modified", "stream", cfg.Name,
			"field", strings.Join(fields, ","), "actual", strings.Join(have, ","), "desired", strings.Join(want, ","))
	}
	if cfg.Name == s.raw.Name && actual.Retention == jetstream.InterestPolicy {
		return checkInterestConsumers(ctx, stream, s.raw.Subjects[0])
	}
	return nil
}

// Durable names follow the contracts/ENV.md CONSUMER_NAME defaults ("archiver"
// and "processor"); Site A does not override CONSUMER_NAME.
var interestDurables = []string{"archiver", "processor"}

var errIncompatibleConsumer = errors.New("incompatible durable pull consumer")

// checkInterestConsumer verifies one durable pull consumer used by the raw
// pipeline. JetStream can acknowledge publishes even when there is no interest.
func checkInterestConsumer(ctx context.Context, stream jetstream.Stream, name, subject string) error {
	consumer, err := stream.Consumer(ctx, name)
	if err != nil {
		return fmt.Errorf("interest stream requires %s durable: %w", name, err)
	}
	cfg := consumer.CachedInfo().Config
	captures := cfg.FilterSubject == subject || slices.Contains(cfg.FilterSubjects, subject) ||
		(cfg.FilterSubject == "" && len(cfg.FilterSubjects) == 0)
	if cfg.Durable != name || cfg.AckPolicy != jetstream.AckExplicitPolicy || cfg.DeliverSubject != "" || !captures {
		return fmt.Errorf("interest stream requires %s durable pull consumer with explicit ACK and either no filter or an exact filter for %s: %w", name, subject, errIncompatibleConsumer)
	}
	return nil
}

func checkInterestConsumers(ctx context.Context, stream jetstream.Stream, subject string) error {
	for _, name := range interestDurables {
		if err := checkInterestConsumer(ctx, stream, name, subject); err != nil {
			return err
		}
	}
	return nil
}

func isDefinitiveCheckError(err error) bool {
	return errors.Is(err, jetstream.ErrStreamNotFound) ||
		errors.Is(err, jetstream.ErrConsumerNotFound) ||
		errors.Is(err, errIncompatibleConsumer)
}

func checkErrorReason(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, nats.ErrTimeout):
		return "timeout"
	case errors.Is(err, jetstream.ErrNoStreamResponse), errors.Is(err, nats.ErrNoResponders):
		return "no_responders"
	case isAuthError(err):
		return "auth"
	case errors.Is(err, nats.ErrConnectionClosed),
		errors.Is(err, nats.ErrConnectionReconnecting),
		errors.Is(err, nats.ErrDisconnected),
		errors.Is(err, nats.ErrConnectionDraining):
		return "disconnected"
	default:
		return "error"
	}
}

func isAuthError(err error) bool {
	if errors.Is(err, nats.ErrAuthorization) ||
		errors.Is(err, nats.ErrPermissionViolation) ||
		errors.Is(err, nats.ErrAuthExpired) ||
		errors.Is(err, nats.ErrAuthRevoked) ||
		errors.Is(err, nats.ErrAccountAuthExpired) {
		return true
	}
	var apiErr *jetstream.APIError
	return errors.As(err, &apiErr) && (apiErr.Code == 401 || apiErr.Code == 403)
}

func (s *Sink) recordCheckError(ctx context.Context, target, durable string, err error) {
	reason := checkErrorReason(err)
	s.interestCheckErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
	attrs := []any{"target", target, "stream", s.raw.Name, "reason", reason, "error", err}
	if durable != "" {
		attrs = append(attrs, "durable", durable)
	}
	slog.WarnContext(ctx, "Readiness check error; keeping last good state", attrs...)
}

// Check verifies raw-stream reachability and, for Interest, both durables.
// Readiness fails only on definitive results (disconnected, stream not found,
// durable not found, or incompatible durable config). Other lookup errors
// (timeouts, no responders, permission errors) are logged and counted without
// flipping the last good state.
func (s *Sink) Check(ctx context.Context) bool {
	if !s.connected() {
		return false
	}
	stream, err := s.js.Stream(ctx, s.raw.Name)
	if err != nil {
		if isDefinitiveCheckError(err) {
			s.lastRawReady.Store(false)
			return false
		}
		s.recordCheckError(ctx, "stream", "", err)
		return s.lastRawReady.Load()
	}
	if stream.CachedInfo().Config.Retention != jetstream.InterestPolicy {
		s.lastRawReady.Store(true)
		return true
	}
	var (
		transientErr     error
		transientDurable string
	)
	for _, name := range interestDurables {
		if err := checkInterestConsumer(ctx, stream, name, s.raw.Subjects[0]); err != nil {
			if isDefinitiveCheckError(err) {
				s.lastRawReady.Store(false)
				return false
			}
			if transientErr == nil {
				transientErr = err
				transientDurable = name
			}
		}
	}
	if transientErr != nil {
		s.recordCheckError(ctx, "consumer", transientDurable, transientErr)
		return s.lastRawReady.Load()
	}
	s.lastRawReady.Store(true)
	return true
}

func (s *Sink) Store(ctx context.Context, req server.Batch) (bool, error) {
	batchID := req.Envelope.BatchId
	received := strconv.FormatInt(req.ReceivedAt.UnixMilli(), 10)
	newMsg := func(subject string) *nats.Msg {
		msg := nats.NewMsg(subject)
		msg.Header.Set("Jammy-Ingest-Id", req.IngestID)
		msg.Header.Set("Jammy-Received-At-Ms", received)
		propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(msg.Header))
		return msg
	}

	if len(req.Result.Accepted) == 0 {
		return s.quarantine(ctx, req, newMsg)
	}
	body, encoding := req.Wire, req.Encoding
	if req.Media != protobuf || len(req.Result.Rejected) > 0 {
		raw, err := proto.Marshal(&pb.EventBatch{
			BatchId: batchID, ProducerId: req.Envelope.ProducerId, Events: req.Result.Accepted,
		})
		if err != nil {
			return false, err
		}
		body, encoding = s.encoder.EncodeAll(raw, nil), "zstd"
	}

	msg := newMsg(s.raw.Subjects[0])
	msg.Data = body
	msg.Header.Set("Nats-Msg-Id", batchID)
	msg.Header.Set("Content-Type", protobuf)
	if encoding != "" {
		msg.Header.Set("Content-Encoding", encoding)
	}
	ack, err := s.publish(ctx, msg, s.raw.Name)
	if err != nil {
		return false, err
	}
	_, _ = s.quarantine(ctx, req, newMsg)
	return ack.Duplicate, nil
}

// quarantine publishes rejected events. Failures are counted and logged, and
// the first one is returned. Store ignores it for batches with accepted events.
// It reports true only when every publish succeeded and each was a duplicate.
func (s *Sink) quarantine(ctx context.Context, req server.Batch, newMsg func(string) *nats.Msg) (bool, error) {
	if len(req.Result.Rejected) == 0 {
		return true, nil
	}
	batchID := req.Envelope.BatchId
	qctx, cancel := context.WithTimeout(ctx, quarantineBudget)
	defer cancel()
	type pending struct {
		future jetstream.PubAckFuture
		reason string
	}
	var (
		futures  []pending
		failed   = map[string]int64{}
		firstErr error
	)
	fail := func(reason string, err error) {
		failed[reason]++
		if firstErr == nil {
			firstErr = err
		}
	}
	rejections := req.Result.Rejected
	for index, event := range req.Envelope.Events {
		if len(rejections) == 0 {
			break
		}
		rejected := rejections[0]
		// Validate retains each decoded event pointer in input order.
		if event != rejected.Event {
			continue
		}
		rejections = rejections[1:]
		if err := qctx.Err(); err != nil {
			fail(rejected.Reason, err)
			continue
		}
		msg := newMsg(s.rejected.Subjects[0])
		data, err := proto.Marshal(event)
		if err != nil {
			fail(rejected.Reason, err)
			continue
		}
		msg.Data = data
		msg.Header.Set("Nats-Msg-Id", fmt.Sprintf("%s:q:%d", batchID, index))
		msg.Header.Set("Jammy-Batch-Id", batchID)
		msg.Header.Set("Jammy-Reason", rejected.Reason)
		future, err := s.js.PublishMsgAsync(msg, jetstream.WithExpectStream(s.rejected.Name))
		if err != nil {
			fail(rejected.Reason, err)
			continue
		}
		futures = append(futures, pending{future, rejected.Reason})
	}
	allDuplicate := true
	for _, p := range futures {
		select {
		case ack := <-p.future.Ok():
			allDuplicate = allDuplicate && ack.Duplicate
		case err := <-p.future.Err():
			fail(p.reason, err)
		case <-qctx.Done():
			fail(p.reason, qctx.Err())
		}
	}
	if firstErr == nil {
		return allDuplicate, nil
	}
	var total int64
	for reason, count := range failed {
		total += count
		s.failures.Add(ctx, count, metric.WithAttributes(attribute.String("reason", reason)))
	}
	slog.WarnContext(ctx, "Quarantine publish failed", "batch_id", batchID, "failed", total, "error", firstErr)
	return false, firstErr
}

// publish stores msg in stream, retrying within s.publishRetryTotal while the
// stream has no responder or an attempt times out. After a timed-out attempt the
// stream may hold the message, so a later duplicate ack is reported as new: this
// request stored the batch.
func (s *Sink) publish(ctx context.Context, msg *nats.Msg, stream string) (*jetstream.PubAck, error) {
	ctx, cancel := context.WithTimeout(ctx, s.publishRetryTotal)
	defer cancel()
	stored := false
	for {
		attempt, cancelAttempt := context.WithTimeout(ctx, publishAttemptTimeout)
		ack, err := s.js.PublishMsg(attempt, msg, jetstream.WithExpectStream(stream))
		timedOut := errors.Is(attempt.Err(), context.DeadlineExceeded)
		cancelAttempt()
		if err == nil {
			if stored {
				ack.Duplicate = false
			}
			return ack, nil
		}
		stored = stored || timedOut
		// An earlier attempt that timed out may have stored the message: the
		// caller answers 503, and the client's retry is then a replay.
		giveUp := func() (*jetstream.PubAck, error) {
			if stored {
				s.publishUnconfirmed.Add(ctx, 1)
				slog.WarnContext(ctx, "Publish not confirmed; batch may be stored",
					"batch_id", msg.Header.Get("Nats-Msg-Id"), "stream", stream, "stored", stored, "error", err)
			}
			return nil, err
		}
		if !retryable(err, timedOut) || ctx.Err() != nil {
			return giveUp()
		}
		reason := "no_responders"
		if timedOut {
			reason = "timeout"
		}
		s.publishRetries.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
		slog.WarnContext(ctx, "Publish retry", "batch_id", msg.Header.Get("Nats-Msg-Id"), "stream", stream, "reason", reason, "error", err)
		select {
		case <-ctx.Done():
			return giveUp()
		case <-time.After(publishRetryWait):
		}
	}
}

// retryable reports whether a failed publish attempt may succeed later: no
// stream responder (no leader yet), or the attempt's own deadline expired.
// Stream errors such as a full stream are final.
func retryable(err error, attemptTimedOut bool) bool {
	if errors.Is(err, jetstream.ErrNoStreamResponse) || errors.Is(err, nats.ErrNoResponders) {
		return true
	}
	return attemptTimedOut && errors.Is(err, context.DeadlineExceeded)
}

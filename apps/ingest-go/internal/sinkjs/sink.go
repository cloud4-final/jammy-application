package sinkjs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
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

type Sink struct {
	js        jetstream.JetStream
	connected func() bool
	raw       jetstream.StreamConfig
	rejected  jetstream.StreamConfig
	failures  metric.Int64Counter
	encoder   *zstd.Encoder
}

func New(js jetstream.JetStream, connected func() bool, name string, maxAge time.Duration, maxBytes int64, quarantineAge time.Duration, quarantineBytes int64, replicas, quarantineReplicas int, meter metric.Meter) (*Sink, error) {
	raw := streamConfig(name, "jammy.raw."+name, maxAge, maxBytes, replicas)
	rejected := streamConfig("quarantine-"+name, "jammy.quarantine."+name, quarantineAge, quarantineBytes, quarantineReplicas)
	failures, err := meter.Int64Counter("jammy_ingest_quarantine_failures")
	// Shared for the process lifetime; EncodeAll is safe for concurrent use.
	encoder, encoderErr := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(1)))
	return &Sink{js: js, connected: connected, raw: raw, rejected: rejected, failures: failures, encoder: encoder}, errors.Join(err, encoderErr)
}

func streamConfig(name, subject string, maxAge time.Duration, maxBytes int64, replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name: name, Subjects: []string{subject}, MaxAge: maxAge, MaxBytes: maxBytes,
		Discard: jetstream.DiscardNew, Storage: jetstream.FileStorage,
		Compression: jetstream.NoCompression, Replicas: replicas, Duplicates: 2 * time.Minute,
	}
}

// Prepare creates missing streams and never modifies existing ones.
func (s *Sink) Prepare(ctx context.Context) error {
	if !s.connected() {
		return errors.New("NATS unavailable")
	}
	for _, cfg := range []jetstream.StreamConfig{s.raw, s.rejected} {
		if err := s.ensure(ctx, cfg); err != nil {
			return fmt.Errorf("stream %s: %w", cfg.Name, err)
		}
	}
	return nil
}

func (s *Sink) ensure(ctx context.Context, cfg jetstream.StreamConfig) error {
	stream, err := s.js.Stream(ctx, cfg.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		_, err = s.js.CreateStream(ctx, cfg)
		if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			return nil
		}
		return err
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
	if len(fields) > 0 {
		slog.Warn("Stream config differs from desired; not modified", "stream", cfg.Name,
			"field", strings.Join(fields, ","), "actual", strings.Join(have, ","), "desired", strings.Join(want, ","))
	}
	return nil
}

func (s *Sink) Check(ctx context.Context) bool {
	if !s.connected() {
		return false
	}
	for _, cfg := range []jetstream.StreamConfig{s.raw, s.rejected} {
		if _, err := s.js.Stream(ctx, cfg.Name); err != nil {
			return false
		}
	}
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
		return s.quarantine(ctx, req, newMsg), nil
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
	s.quarantine(ctx, req, newMsg)
	return ack.Duplicate, nil
}

// quarantine publishes rejected events best-effort. Failures are counted and
// logged but never returned. It reports true only when every publish succeeded
// and each was a duplicate.
func (s *Sink) quarantine(ctx context.Context, req server.Batch, newMsg func(string) *nats.Msg) bool {
	if len(req.Result.Rejected) == 0 {
		return true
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
		return allDuplicate
	}
	var total int64
	for reason, count := range failed {
		total += count
		s.failures.Add(ctx, count, metric.WithAttributes(attribute.String("reason", reason)))
	}
	slog.WarnContext(ctx, "Quarantine publish failed", "batch_id", batchID, "failed", total, "error", firstErr)
	return false
}

func (s *Sink) publish(ctx context.Context, msg *nats.Msg, stream string) (*jetstream.PubAck, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return s.js.PublishMsg(ctx, msg, jetstream.WithExpectStream(stream))
}

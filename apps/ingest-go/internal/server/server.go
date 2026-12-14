package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/cloud4-final/jammy-application/libs/go/codec"
	"github.com/cloud4-final/jammy-application/libs/go/gate"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
)

const route = "/v1/batches"

// statusClientClosed is recorded when the client left before storage finished.
const statusClientClosed = 499

// RejectReasons lists the reasons gate.Validate gives for a rejected event. It
// seeds the result and reason counters so each series exists at 0 from startup.
var RejectReasons = []string{
	"bad_event_id", "bad_routing_key", "unknown_profile", "unsupported_version", "bad_event_time",
	"bad_payload", "out_of_range", "duplicate_in_batch", "bad_attrs",
}

type Config struct {
	Instance            string
	MaxBody, MaxDecoded int64
	Inflight            int
	InflightBytes       int64
	Gate                gate.Config
	// Replay authenticates replayed batches. Nil rejects every request with replay headers.
	Replay *hmacauth.Auth
}

// replayPrefix marks a replay request: any header with it must pass the
// hmacauth replay contract.
const replayPrefix = "X-Jammy-Replay-"

// ValidateInflightBudget ensures a request at both size limits can be admitted.
func (cfg Config) ValidateInflightBudget() error {
	// Check the reserve without overflowing when the size envs are very large.
	remaining := cfg.InflightBytes - requestOverhead
	if remaining < 0 || cfg.MaxBody > remaining/2 || cfg.MaxDecoded > (remaining-2*cfg.MaxBody)/4 {
		return errors.New("INGEST_INFLIGHT_BYTES is too small for the configured request size limits")
	}
	return nil
}

const requestOverhead = 1 << 20

// requestBytes is the reservation made before the body is read: the wire buffers
// and, for uncompressed input, the decoded envelope that shares them.
func (cfg Config) requestBytes(r *http.Request) int64 {
	wire := cfg.MaxBody
	if r.ContentLength >= 0 {
		wire = min(r.ContentLength, wire)
	}
	if isZstd(r) {
		return requestOverhead + 2*wire
	}
	return requestOverhead + 2*wire + 4*min(wire, cfg.MaxDecoded)
}

func isZstd(r *http.Request) bool {
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "zstd")
}

// zstdBytes reserves for the decoder window, chunks, joined output and decoded
// envelope. The frame header gives the size; a frame without one may reach the limit.
func (cfg Config) zstdBytes(wire []byte) int64 {
	var header zstd.Header
	if err := header.Decode(wire); err != nil {
		return 0 // the decoder rejects the frame before it allocates
	}
	size := uint64(cfg.MaxDecoded)
	if header.HasFCS {
		size = min(size, max(header.FrameContentSize, header.WindowSize))
	}
	return 4 * int64(size)
}

type Batch struct {
	Envelope   *pb.EventBatch
	Wire       []byte
	Media      string
	Encoding   string
	IngestID   string
	ReceivedAt time.Time
	Result     gate.Result
}

type Sink interface {
	Store(context.Context, Batch) (duplicate bool, err error)
}

type Backend interface {
	Sink
	Prepare(context.Context) error
	Check(context.Context) bool
}

type Receipt struct {
	BatchID   string         `json:"batch_id"`
	Accepted  int            `json:"accepted"`
	Rejected  int            `json:"rejected"`
	Reasons   map[string]int `json:"reasons"`
	Duplicate bool           `json:"duplicate"`
}

type Intake struct {
	config            Config
	sink              Sink
	handler           http.Handler
	slots             chan struct{}
	inflight          atomic.Int64
	reservedBytes     atomic.Int64
	ready, draining   atomic.Bool
	events, bytes     metric.Int64Counter
	duration, storage metric.Float64Histogram
	gate              func(context.Context) error
	gateRejected      metric.Int64Counter
}

func New(cfg Config, sink Sink, meter metric.Meter) (*Intake, error) {
	if err := cfg.ValidateInflightBudget(); err != nil {
		return nil, err
	}
	i := &Intake{config: cfg, sink: sink, slots: make(chan struct{}, cfg.Inflight)}
	var eventsErr, bytesErr, durationErr, storageErr, inflightErr, limitErr, gateErr error
	i.events, eventsErr = meter.Int64Counter("jammy_ingest_events")
	i.bytes, bytesErr = meter.Int64Counter("jammy_ingest_bytes")
	i.gateRejected, gateErr = meter.Int64Counter("jammy_ingest_lease_gate_rejected")
	i.duration, durationErr = meter.Float64Histogram("http.server.request.duration", metric.WithUnit("s"))
	i.storage, storageErr = meter.Float64Histogram("jammy_ingest_store_duration", metric.WithUnit("s"))
	_, inflightErr = meter.Int64ObservableGauge(
		"jammy_ingest_inflight_requests",
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(i.inflight.Load())
			return nil
		}),
	)
	_, limitErr = meter.Int64ObservableGauge(
		"jammy_ingest_inflight_limit",
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(int64(cfg.Inflight))
			return nil
		}),
	)
	if eventsErr == nil {
		// Counters appear on first use only. Add 0 so dashboards see every series from startup.
		for _, result := range []string{"accepted", "too_large", "canceled"} {
			i.events.Add(context.Background(), 0, eventLabels(result, ""))
		}
		for _, reason := range RejectReasons {
			i.events.Add(context.Background(), 0, eventLabels("rejected", reason))
		}
	}
	if gateErr == nil {
		i.gateRejected.Add(context.Background(), 0)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+route, i.submit)
	i.handler = mux
	return i, errors.Join(eventsErr, bytesErr, durationErr, storageErr, inflightErr, limitErr, gateErr)
}

func (i *Intake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	i.handler.ServeHTTP(w, r)
}

func (i *Intake) SetReady(value bool) { i.ready.Store(value) }

// SetGate adds a check that runs before each batch. A non-nil error answers 503.
func (i *Intake) SetGate(gate func(context.Context) error) { i.gate = gate }
func (i *Intake) Drain()                                   { i.draining.Store(true) }
func (i *Intake) Ready(context.Context) bool {
	return i.ready.Load() && !i.draining.Load()
}

// checkFailureLimit is the number of consecutive failed checks that marks
// the intake unready. A single slow or failed check does not reject batches.
const checkFailureLimit = 3

func (i *Intake) Maintain(ctx context.Context, sink Backend) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var (
		refresh  time.Time
		prepared bool
		failures int
		lastErr  string
	)
	for ctx.Err() == nil {
		healthy := true
		if !time.Now().Before(refresh) {
			prepare, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := sink.Prepare(prepare)
			cancel()
			if err == nil {
				prepared, lastErr = true, ""
				refresh = time.Now().Add(10 * time.Minute)
			} else {
				healthy = false
				refresh = time.Time{}
				if err.Error() != lastErr && ctx.Err() == nil {
					lastErr = err.Error()
					slog.Warn("Storage prepare failed", "error", err)
				}
			}
		}
		if healthy {
			check, cancel := context.WithTimeout(ctx, 2*time.Second)
			healthy = sink.Check(check)
			cancel()
		}
		if healthy {
			failures = 0
		} else {
			failures++
		}
		ready := prepared && failures < checkFailureLimit
		if !ready {
			refresh = time.Time{}
			if i.ready.Load() {
				slog.Warn("Storage dependency unavailable")
			}
		} else if !i.ready.Load() {
			slog.Info("Storage dependency ready")
		}
		i.SetReady(ready)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (i *Intake) submit(w http.ResponseWriter, r *http.Request) {
	received := time.Now().UTC()
	ctx := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
	ctx, span := otel.Tracer("ingest").Start(
		ctx,
		"POST "+route,
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			attribute.String("http.request.method", http.MethodPost),
			attribute.String("http.route", route),
		),
	)
	defer span.End()
	status := http.StatusInternalServerError
	defer func() {
		span.SetAttributes(attribute.Int("http.response.status_code", status))
		if status >= http.StatusInternalServerError {
			span.SetStatus(codes.Error, "")
		}
		i.duration.Record(ctx, time.Since(received).Seconds(), metric.WithAttributes(
			attribute.String("http.request.method", http.MethodPost),
			attribute.String("http.route", route),
			attribute.Int("http.response.status_code", status),
		))
	}()
	if i.draining.Load() || !i.ready.Load() {
		// Prevent net/http from draining an unread body before sending the response.
		w.Header().Set("Connection", "close")
		status = unavailable(w)
		return
	}
	if i.gate != nil {
		if err := i.gate(ctx); err != nil {
			w.Header().Set("Connection", "close")
			i.gateRejected.Add(ctx, 1)
			slog.DebugContext(ctx, "Batch rejected", "status", http.StatusServiceUnavailable, "reason", "lease_stale", "error", err)
			status = unavailable(w)
			return
		}
	}
	select {
	case i.slots <- struct{}{}:
		i.inflight.Add(1)
		defer func() {
			i.inflight.Add(-1)
			<-i.slots
		}()
	default:
		w.Header().Set("Connection", "close")
		slog.DebugContext(ctx, "Batch rejected", "status", http.StatusTooManyRequests, "reason", "inflight_limit")
		status = problem(w, http.StatusTooManyRequests, "too_many_requests", "Too Many Requests", "Ingest is busy", "1")
		return
	}
	weight := i.config.requestBytes(r)
	if !i.reserve(weight) {
		w.Header().Set("Connection", "close")
		slog.DebugContext(ctx, "Batch rejected", "status", http.StatusTooManyRequests, "reason", "inflight_bytes")
		status = busy(w)
		return
	}
	defer i.reservedBytes.Add(-weight)
	status = i.accept(ctx, w, r, received)
}

func (i *Intake) reserve(weight int64) bool {
	for used := i.reservedBytes.Load(); weight <= i.config.InflightBytes-used; used = i.reservedBytes.Load() {
		if i.reservedBytes.CompareAndSwap(used, used+weight) {
			return true
		}
	}
	return false
}

func isReplay(h http.Header) bool {
	for name := range h {
		if strings.HasPrefix(http.CanonicalHeaderKey(name), replayPrefix) {
			return true
		}
	}
	return false
}

// replayHeaders checks a replay request before its body is read. It returns the
// signed headers and the original receive time, or a nonzero status it wrote.
func (i *Intake) replayHeaders(w http.ResponseWriter, r *http.Request) (hmacauth.Signed, int64, int) {
	value := r.Header.Get(hmacauth.ReplayReceivedAtHeader)
	receivedMs, err := strconv.ParseInt(value, 10, 64)
	if err != nil || receivedMs <= 0 || strings.TrimLeft(value, "0123456789") != "" {
		return hmacauth.Signed{}, 0, problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "Invalid "+hmacauth.ReplayReceivedAtHeader, "")
	}
	if i.config.Replay == nil {
		return hmacauth.Signed{}, 0, problem(w, http.StatusUnauthorized, "unauthorized", "Unauthorized", "Replay is not enabled", "")
	}
	signed, code := i.config.Replay.ValidateHeaders(r.Header)
	if code == "" && signed.KeyID != hmacauth.ReplayKeyID {
		code = "unknown_key"
	}
	if code != "" {
		return hmacauth.Signed{}, 0, problem(w, http.StatusUnauthorized, code, "Unauthorized", "Replay authentication failed", "")
	}
	return signed, receivedMs, 0
}

func (i *Intake) accept(ctx context.Context, w http.ResponseWriter, r *http.Request, received time.Time) int {
	replay := isReplay(r.Header)
	var signed hmacauth.Signed
	var receivedMs int64
	if replay {
		var status int
		if signed, receivedMs, status = i.replayHeaders(w, r); status != 0 {
			slog.DebugContext(ctx, "Replay rejected", "status", status)
			return status
		}
	}
	wire, err := io.ReadAll(http.MaxBytesReader(w, r.Body, i.config.MaxBody))
	if err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			slog.DebugContext(ctx, "Batch rejected", "status", http.StatusRequestEntityTooLarge, "reason", "wire_limit")
			return tooLarge(w, "Request body exceeds the wire size limit")
		}
		slog.DebugContext(ctx, "Batch rejected", "status", http.StatusBadRequest, "reason", "body_interrupted", "error", err)
		return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "Request body was interrupted", "")
	}
	if replay {
		rawPath, _, _ := strings.Cut(r.RequestURI, "?")
		if !signed.VerifyReplay(r.Method, rawPath, wire, receivedMs) {
			slog.DebugContext(ctx, "Replay rejected", "status", http.StatusUnauthorized, "reason", "bad_signature")
			return problem(w, http.StatusUnauthorized, "bad_signature", "Unauthorized", "Replay authentication failed", "")
		}
		// The gate and storage use the original receive time; the duration metric does not.
		received = time.UnixMilli(receivedMs).UTC()
	}
	i.bytes.Add(ctx, int64(len(wire)), metric.WithAttributes(attribute.String("kind", "wire")))
	media, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
	media = strings.ToLower(strings.TrimSpace(media))
	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	if isZstd(r) {
		weight := i.config.zstdBytes(wire)
		if !i.reserve(weight) {
			slog.DebugContext(ctx, "Batch rejected", "status", http.StatusTooManyRequests, "reason", "inflight_bytes")
			return busy(w)
		}
		defer i.reservedBytes.Add(-weight)
	}
	batch, decoded, err := codec.DecodeBatch(wire, media, encoding, i.config.MaxBody, i.config.MaxDecoded)
	if err != nil {
		var failure *codec.HTTPError
		if errors.As(err, &failure) && failure.Status == http.StatusRequestEntityTooLarge {
			slog.DebugContext(ctx, "Batch rejected", "status", http.StatusRequestEntityTooLarge, "reason", "decoded_limit", "size", len(wire))
			return tooLarge(w, failure.Msg)
		}
		slog.DebugContext(ctx, "Batch rejected", "status", http.StatusBadRequest, "reason", "decode_failed", "size", len(wire), "error", err)
		return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", err.Error(), "")
	}
	i.bytes.Add(ctx, int64(len(decoded)), metric.WithAttributes(attribute.String("kind", "decompressed")))
	result := gate.Validate(batch, received, i.config.Gate)

	start := time.Now()
	storeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	duplicate, err := i.sink.Store(storeCtx, Batch{
		Envelope: batch, Wire: wire, Media: media, Encoding: encoding, IngestID: i.config.Instance,
		ReceivedAt: received, Result: result,
	})
	i.storage.Record(ctx, time.Since(start).Seconds())
	switch {
	case err == nil:
	case errors.Is(err, nats.ErrMaxPayload):
		// The broker will never accept this size, so a retry cannot succeed.
		slog.WarnContext(ctx, "Batch exceeds storage max payload", "batch_id", batch.BatchId, "size", len(wire), "error", err)
		i.events.Add(ctx, int64(len(batch.Events)), eventLabels("too_large", ""))
		return tooLarge(w, "Batch exceeds the storage max payload; split it into smaller batches")
	case r.Context().Err() != nil && errors.Is(err, context.Canceled):
		// The client left; this is not a storage failure.
		slog.DebugContext(ctx, "Batch storage canceled by client", "batch_id", batch.BatchId)
		i.events.Add(context.WithoutCancel(ctx), int64(len(batch.Events)), eventLabels("canceled", ""))
		w.WriteHeader(statusClientClosed)
		return statusClientClosed
	default:
		slog.WarnContext(ctx, "Batch storage failed", "batch_id", batch.BatchId, "error", err)
		return unavailable(w)
	}

	receipt := Receipt{BatchID: batch.BatchId, Reasons: make(map[string]int), Duplicate: duplicate}
	if !duplicate {
		receipt.Accepted = len(result.Accepted)
		receipt.Rejected = len(result.Rejected)
		for _, rejected := range result.Rejected {
			receipt.Reasons[rejected.Reason]++
		}
		if receipt.Accepted > 0 {
			i.events.Add(ctx, int64(receipt.Accepted), eventLabels("accepted", ""))
		}
		for reason, count := range receipt.Reasons {
			i.events.Add(ctx, int64(count), eventLabels("rejected", reason))
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(receipt)
	return http.StatusAccepted
}

func eventLabels(result, reason string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("result", result), attribute.String("reason", reason))
}

func busy(w http.ResponseWriter) int {
	return problem(w, http.StatusTooManyRequests, "too_many_requests", "Too Many Requests", "Ingest is busy", "1")
}

func tooLarge(w http.ResponseWriter, detail string) int {
	return problem(w, http.StatusRequestEntityTooLarge, "payload_too_large", "Payload Too Large", detail, "")
}

// unavailableDetail tells the client that a batch answered with 503 may still
// be stored: a JetStream ack can time out after the stream stored the message.
// A retry with the same batch_id is then answered as a replay.
const unavailableDetail = "The batch was not stored or its storage was not confirmed; retry with the same batch_id"

func unavailable(w http.ResponseWriter) int {
	return problem(w, http.StatusServiceUnavailable, "unavailable", "Unavailable", unavailableDetail, "2")
}

func problem(w http.ResponseWriter, status int, code, title, detail, retry string) int {
	if retry != "" {
		w.Header().Set("Retry-After", retry)
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Type   string `json:"type"`
		Title  string `json:"title"`
		Status int    `json:"status"`
		Detail string `json:"detail"`
	}{"https://jammy.dev/problems/" + code, title, status, detail})
	return status
}

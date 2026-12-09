// Package api serves the signed instruction intake and status endpoints.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cloud4-final/jammy-application/apps/instruction-api/internal/repo"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/cloud4-final/jammy-application/libs/go/instruction"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	service        = "instruction-api"
	collection     = "/v1/instructions"
	itemPrefix     = collection + "/"
	itemRoute      = collection + "/{id}"
	unmatchedRoute = "unmatched"
)

// fencedLogEvery limits the fenced-write Warn log to the first rejection of a
// fenced period and then every fencedLogEvery-th one.
const fencedLogEvery = 100

// resultLabels are the values of the result label of jammy_instruction_requests.
var resultLabels = []string{"existing", "accepted", "unauthorized", "not_found", "conflict", "invalid", "error", "fenced"}

var leaseEpochPattern = regexp.MustCompile(`^[0-9]{1,19}$`)

// idempotencyHeader names the optional retry key. Like the lease epoch header,
// it is excluded from the signing input.
const idempotencyHeader = "Idempotency-Key"

// idempotencyKeyPattern accepts 1 to 255 visible ASCII characters.
var idempotencyKeyPattern = regexp.MustCompile(`^[!-~]{1,255}$`)

// Defaults of LEASE_EPOCH_HEADER, INSTRUCTION_ID_FIELD and INSTRUCTION_POST_PATHS.
// The second entries accept the AWS command router's request shape.
var (
	DefaultEpochHeaders = []string{"X-Jammy-Lease-Epoch", "X-Lease-Epoch"}
	DefaultIDFields     = []string{"instruction_id", "command_id"}
	DefaultPostPaths    = []string{collection, "/commands"}
)

// Options configures the request limits and the accepted request shapes.
// Empty lists use the defaults.
type Options struct {
	MaxBody int64
	// EpochHeaders lists the lease epoch headers in priority order.
	EpochHeaders []string
	// IDFields lists the body fields that carry the instruction ID in priority order.
	IDFields []string
	// PostPaths lists the paths that accept new instructions.
	PostPaths []string
}

// Store is the persistence used by the handler.
type Store interface {
	// Submit stores in. keyID is the authenticated HMAC key ID; with a nonempty
	// idempotencyKey the pair (keyID, idempotencyKey) identifies a retry.
	Submit(ctx context.Context, in instruction.Instruction, body []byte, leaseEpoch *int64, keyID, idempotencyKey string) (repo.Receipt, bool, error)
	Detail(ctx context.Context, id string) (*repo.Detail, error)
}

type Handler struct {
	auth     *hmacauth.Auth
	store    Store
	maxBody  int64
	epochs   []string
	idFields []string
	posts    []string
	requests metric.Int64Counter
	duration metric.Float64Histogram
	// fenced counts consecutive fenced rejections; it resets on any other store outcome.
	fenced atomic.Int64
}

func New(auth *hmacauth.Auth, store Store, options Options, meter metric.Meter) (*Handler, error) {
	requests, err := meter.Int64Counter("jammy_instruction_requests")
	if err != nil {
		return nil, err
	}
	duration, err := meter.Float64Histogram("http.server.request.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	for _, label := range resultLabels {
		requests.Add(context.Background(), 0, metric.WithAttributes(attribute.String("result", label)))
	}
	return &Handler{
		auth: auth, store: store, maxBody: options.MaxBody,
		epochs:   orDefault(options.EpochHeaders, DefaultEpochHeaders),
		idFields: orDefault(options.IDFields, DefaultIDFields),
		posts:    orDefault(options.PostPaths, DefaultPostPaths),
		requests: requests, duration: duration,
	}, nil
}

func orDefault(values, fallback []string) []string {
	if len(values) == 0 {
		return fallback
	}
	return values
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	route := h.match(r.URL.Path)
	ctx := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
	name := r.Method
	if route != unmatchedRoute {
		name += " " + route
	}
	ctx, span := otel.Tracer(service).Start(ctx, name, trace.WithSpanKind(trace.SpanKindServer))
	result := h.dispatch(ctx, r.WithContext(ctx), route)

	span.SetAttributes(attribute.String("http.request.method", r.Method))
	if route != unmatchedRoute {
		span.SetAttributes(attribute.String("http.route", route))
	}
	span.SetAttributes(attribute.Int("http.response.status_code", result.status))
	if result.status >= 500 {
		span.SetStatus(codes.Error, "")
	}
	span.End()
	if route != "/" {
		label := result.label
		if label == "" {
			label = resultLabel(result.status)
		}
		if label != "" {
			h.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", label)))
		}
	}
	method := r.Method
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodOptions, http.MethodConnect, http.MethodTrace:
	default:
		method = "_OTHER" // OTel HTTP semconv value for unknown methods
	}
	h.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(
		attribute.String("http.request.method", method),
		attribute.String("http.route", route),
		attribute.Int("http.response.status_code", result.status),
	))

	for key, values := range result.header {
		w.Header()[key] = values
	}
	w.WriteHeader(result.status)
	_, _ = w.Write(result.body)
}

func (h *Handler) match(path string) string {
	switch {
	case path == "/":
		return "/"
	case slices.Contains(h.posts, path):
		return path
	case strings.HasPrefix(path, itemPrefix):
		return itemRoute
	default:
		return unmatchedRoute
	}
}

func resultLabel(status int) string {
	switch {
	case status == 200:
		return "existing"
	case status == 202:
		return "accepted"
	case status == 401:
		return "unauthorized"
	case status == 404:
		return "not_found"
	case status == 409:
		return "conflict"
	case status >= 500:
		return "error"
	case status >= 400:
		return "invalid"
	default:
		return ""
	}
}

func (h *Handler) dispatch(ctx context.Context, r *http.Request, route string) (result response) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if recovered == http.ErrAbortHandler {
				panic(recovered)
			}
			slog.ErrorContext(ctx, "Instruction request failed (panic)", "panic", fmt.Sprint(recovered), "stack", string(debug.Stack()))
			result = problemWithStatus("unavailable", http.StatusInternalServerError)
		}
	}()
	if route == unmatchedRoute {
		return problem("not_found")
	}
	allowed := http.MethodGet
	if route != "/" && route != itemRoute {
		allowed = http.MethodPost
	}
	switch {
	case r.Method != allowed:
		result = problemWithStatus("bad_request", http.StatusMethodNotAllowed)
		result.header.Set("Allow", allowed)
		return result
	case route == "/":
		return jsonResponse(http.StatusOK, map[string]string{"status": "ok"})
	case route == itemRoute:
		return h.get(ctx, r, strings.TrimPrefix(r.URL.Path, itemPrefix))
	default:
		return h.post(ctx, r)
	}
}

// authenticatedBody validates the HMAC headers, reads the body within the limit and verifies the signature.
// It returns the body and the authenticated key ID.
func (h *Handler) authenticatedBody(r *http.Request) ([]byte, string, *response) {
	signed, code := h.auth.ValidateHeaders(r.Header)
	if code != "" {
		logUnauthorized(r.Context(), code, "")
		return nil, "", closing(problem(code))
	}
	if r.ContentLength > h.maxBody {
		return nil, "", closing(problem("payload_too_large"))
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, h.maxBody+1))
	if err != nil {
		return nil, "", closing(problem("bad_request"))
	}
	if int64(len(body)) > h.maxBody {
		return nil, "", closing(problem("payload_too_large"))
	}
	rawPath, _, _ := strings.Cut(r.RequestURI, "?")
	if !isASCII(rawPath) || !signed.Verify(r.Method, rawPath, body) {
		logUnauthorized(r.Context(), "bad_signature", signed.KeyID)
		failed := problem("bad_signature")
		return nil, "", &failed
	}
	return body, signed.KeyID, nil
}

// logUnauthorized logs a 401 with its reason. keyID is set only when it names a
// configured key; the signature and the key ID a client sent are never logged.
func logUnauthorized(ctx context.Context, reason, keyID string) {
	attrs := []any{"reason", reason}
	switch {
	case keyID != "":
		attrs = append(attrs, "key_id", keyID)
	case reason == "unknown_key":
		attrs = append(attrs, "key_known", false)
	}
	slog.WarnContext(ctx, "Instruction request unauthorized", attrs...)
}

// logRejected logs a 409 or 422 outcome at Info with its reason.
func logRejected(ctx context.Context, code, keyID, instructionID string) response {
	slog.InfoContext(ctx, "Instruction rejected", "reason", code, "status", problems[code].status,
		"key_id", keyID, "instruction_id", instructionID)
	return problem(code)
}

func (h *Handler) post(ctx context.Context, r *http.Request) response {
	body, keyID, failed := h.authenticatedBody(r)
	if failed != nil {
		return *failed
	}
	in, err := instruction.Parse(body, h.idFields)
	if err != nil {
		return logRejected(ctx, "invalid_body", keyID, "")
	}
	var leaseEpoch *int64
	if value, present := h.leaseEpochHeader(r.Header); present {
		if !leaseEpochPattern.MatchString(value) {
			return problem("bad_request")
		}
		epoch, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return problem("bad_request")
		}
		leaseEpoch = &epoch
	}
	var idempotencyKey string
	if values, present := r.Header[idempotencyHeader]; present {
		if len(values) != 1 || !idempotencyKeyPattern.MatchString(values[0]) {
			return problem("bad_request")
		}
		idempotencyKey = values[0]
	}
	receipt, created, err := h.store.Submit(ctx, in, body, leaseEpoch, keyID, idempotencyKey)
	if !errors.Is(err, leasefence.ErrFenced) {
		h.fenced.Store(0)
	}
	switch {
	case errors.Is(err, repo.ErrStaleEpoch):
		return logRejected(ctx, "stale_epoch", keyID, in.ID)
	case errors.Is(err, repo.ErrConflict):
		return logRejected(ctx, "conflict", keyID, in.ID)
	case errors.Is(err, leasefence.ErrFenced):
		// The command router keeps the command in SQS for the lease holder.
		if n := h.fenced.Add(1); n%fencedLogEvery == 1 {
			slog.WarnContext(ctx, "Instruction write fenced", "error", err, "rejected_in_period", n)
		}
		result := problem("unavailable")
		result.label = "fenced"
		return result
	case err != nil:
		return storeFailure(ctx, err)
	case created:
		slog.InfoContext(ctx, "Instruction accepted", "instruction_id", in.ID, "key_id", keyID)
		return jsonResponse(http.StatusAccepted, receipt)
	default:
		return jsonResponse(http.StatusOK, receipt)
	}
}

// leaseEpochHeader returns the first configured epoch header that is present, even when empty.
func (h *Handler) leaseEpochHeader(header http.Header) (string, bool) {
	for _, name := range h.epochs {
		if values, present := header[http.CanonicalHeaderKey(name)]; present {
			if len(values) == 0 {
				return "", true
			}
			return values[0], true
		}
	}
	return "", false
}

func (h *Handler) get(ctx context.Context, r *http.Request, id string) response {
	if _, _, failed := h.authenticatedBody(r); failed != nil {
		return *failed
	}
	if strings.ContainsRune(id, 0) {
		return problem("not_found")
	}
	detail, err := h.store.Detail(ctx, id)
	if err != nil {
		return storeFailure(ctx, err)
	}
	if detail == nil {
		return problem("not_found")
	}
	return jsonResponse(http.StatusOK, detail)
}

// storeFailure maps a database or pool error, including the acquire timeout, to 503.
func storeFailure(ctx context.Context, err error) response {
	slog.WarnContext(ctx, "Instruction store unavailable", "error_type", fmt.Sprintf("%T", err), "error", err)
	return problem("unavailable")
}

func closing(result response) *response {
	result.header.Set("Connection", "close")
	return &result
}

func isASCII(value string) bool {
	for i := range len(value) {
		if value[i] >= 0x80 {
			return false
		}
	}
	return true
}

func jsonResponse(status int, value any) response {
	return response{status: status, header: http.Header{"Content-Type": {"application/json"}}, body: mustJSON(value)}
}

// mustJSON encodes compactly without HTML escaping, like Starlette's JSONResponse.
func mustJSON(value any) []byte {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		panic(err)
	}
	return bytes.TrimSuffix(buffer.Bytes(), []byte("\n"))
}

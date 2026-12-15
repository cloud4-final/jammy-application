package server

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	"github.com/cloud4-final/jammy-application/libs/go/gate"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
)

type failingSink struct{ err error }

func (s failingSink) Store(context.Context, Batch) (bool, error) { return false, s.err }

func goldenIntake(t *testing.T, maxBody int64, sink Sink) *Intake {
	t.Helper()
	secret := []byte("golden-secret")
	cfg := Config{
		Instance: "ingest-a1", MaxBody: maxBody, MaxDecoded: 64 << 20, InflightBytes: 768 << 20, Inflight: 2,
		Gate:   gate.Config{MaxPast: 24 * time.Hour, MaxFuture: 5 * time.Minute},
		Replay: hmacauth.New(map[string][]byte{"replay": secret, "other": []byte("x")}, 300).WithHeaders(hmacauth.ReplayHeaders),
	}
	i, err := New(cfg, sink, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	i.SetReady(true)
	return i
}

func goldenBatch(t *testing.T) []byte {
	t.Helper()
	body, err := proto.Marshal(&pb.EventBatch{BatchId: "batch-g", ProducerId: "test", Events: []*pb.Event{{
		EventId: "event-g", RoutingKey: "asset-1", Profile: "synth-small", SchemaVersion: 1,
		EventTimeUnixMs: time.Now().UnixMilli(),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func goldenRequest(body []byte, media, encoding string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/v1/batches", bytes.NewReader(body))
	req.Header.Set("Content-Type", media)
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	return req
}

var update = flag.Bool("update", false, "")

func TestProblemBodiesUnchanged(t *testing.T) {
	cases := []struct {
		name string
		call func(w http.ResponseWriter) int
	}{
		{"busy", busy},
		{"unavailable", unavailable},
		{"too_large_decoded", func(w http.ResponseWriter) int { return tooLarge(w, "decoded body exceeds size limit") }},
		{"too_large_request", func(w http.ResponseWriter) int { return tooLarge(w, "request body exceeds size limit") }},
		{"bad_request_invalid_batch", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "invalid event batch", "")
		}},
		{"bad_request_html_chars", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", `syntax error: unexpected token <html> & "quote"`, "")
		}},
		{"bad_request_unicode", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "잘못된 본문 ", "")
		}},
		{"bad_request_interrupted", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "Request body was interrupted", "")
		}},
		{"bad_request_replay_header", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "Invalid X-Jammy-Replay-Received-At-Ms", "")
		}},
		{"unauthorized_replay_disabled", func(w http.ResponseWriter) int {
			return problem(w, http.StatusUnauthorized, "unauthorized", "Unauthorized", "Replay is not enabled", "")
		}},
		{"unauthorized_replay_failed", func(w http.ResponseWriter) int {
			return problem(w, http.StatusUnauthorized, "stale_timestamp", "Unauthorized", "Replay authentication failed", "")
		}},
		{"bad_signature", func(w http.ResponseWriter) int {
			return problem(w, http.StatusUnauthorized, "bad_signature", "Unauthorized", "Replay authentication failed", "")
		}},
	}
	var got bytes.Buffer
	for _, tc := range cases {
		rec := httptest.NewRecorder()
		status := tc.call(rec)
		fmt.Fprintf(&got, "== %s\nreturn=%d\nstatus=%d\nContent-Type=%s\nRetry-After=%s\nbody=%q\n",
			tc.name, status, rec.Code, rec.Header().Get("Content-Type"), rec.Header().Get("Retry-After"), rec.Body.String())
	}
	batch := goldenBatch(t)
	replayKey := []byte("x")
	now := time.Now().Unix()
	receivedMs := time.Now().Add(-time.Hour).UnixMilli()
	handlerCases := []struct {
		name string
		maxB int64
		sink Sink
		req  func() *http.Request
	}{
		{"handler_replay_unknown_key", 16 << 20, failingSink{}, func() *http.Request {
			req := goldenRequest(batch, "application/x-protobuf", "")
			req.Header.Set(hmacauth.ReplayHeaders.KeyID, "other")
			req.Header.Set(hmacauth.ReplayHeaders.Timestamp, strconv.FormatInt(now, 10))
			req.Header.Set(hmacauth.ReplayHeaders.Signature, hmacauth.SignReplay(replayKey, now, "POST", "/v1/batches", batch, receivedMs))
			req.Header.Set(hmacauth.ReplayReceivedAtHeader, strconv.FormatInt(receivedMs, 10))
			return req
		}},
		{"handler_wire_limit", 8, failingSink{}, func() *http.Request {
			return goldenRequest(batch, "application/x-protobuf", "")
		}},
		{"handler_unsupported_content_type", 16 << 20, failingSink{}, func() *http.Request {
			return goldenRequest(batch, "text/plain", "")
		}},
		{"handler_unsupported_content_encoding", 16 << 20, failingSink{}, func() *http.Request {
			return goldenRequest(batch, "application/x-protobuf", "gzip")
		}},
		{"handler_invalid_zstd_frame", 16 << 20, failingSink{}, func() *http.Request {
			return goldenRequest([]byte("not a zstd frame"), "application/x-protobuf", "zstd")
		}},
		{"handler_invalid_event_batch", 16 << 20, failingSink{}, func() *http.Request {
			return goldenRequest([]byte("not a batch"), "application/x-protobuf", "")
		}},
		{"handler_storage_max_payload", 16 << 20, failingSink{nats.ErrMaxPayload}, func() *http.Request {
			return goldenRequest(batch, "application/x-protobuf", "")
		}},
		{"handler_storage_unavailable", 16 << 20, failingSink{context.DeadlineExceeded}, func() *http.Request {
			return goldenRequest(batch, "application/x-protobuf", "")
		}},
	}
	for _, tc := range handlerCases {
		rec := httptest.NewRecorder()
		goldenIntake(t, tc.maxB, tc.sink).ServeHTTP(rec, tc.req())
		fmt.Fprintf(&got, "== %s\nstatus=%d\nContent-Type=%s\nRetry-After=%s\nbody=%q\n",
			tc.name, rec.Code, rec.Header().Get("Content-Type"), rec.Header().Get("Retry-After"), rec.Body.String())
	}
	const path = "testdata/problem_bodies.golden"
	if *update {
		if err := os.WriteFile(path, got.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Fatalf("problem bodies changed:\n%s", got.String())
	}
}

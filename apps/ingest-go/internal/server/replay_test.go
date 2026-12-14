package server_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/ingest-go/internal/server"
	"github.com/cloud4-final/jammy-application/libs/go/gate"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// captureSink records stored batches without a broker.
type captureSink struct {
	mu      sync.Mutex
	batches []server.Batch
}

func (s *captureSink) Store(_ context.Context, b server.Batch) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batches = append(s.batches, b)
	return false, nil
}

var replaySecret = []byte("replay-secret")

func replayIntake(t *testing.T, sink server.Sink, meter metric.Meter, enabled bool) *server.Intake {
	t.Helper()
	cfg := server.Config{
		Instance: "ingest-a1", MaxBody: 16 << 20, MaxDecoded: 64 << 20, InflightBytes: 768 << 20, Inflight: 2,
		Gate: gate.Config{MaxPast: 24 * time.Hour, MaxFuture: 5 * time.Minute},
	}
	if enabled {
		cfg.Replay = hmacauth.New(map[string][]byte{"replay": replaySecret, "other": []byte("x")}, 300).WithHeaders(hmacauth.ReplayHeaders)
	}
	handler, err := server.New(cfg, sink, meter)
	handler = must(t, handler, err)
	handler.SetReady(true)
	return handler
}

// oldBatch has one event 30h old: outside the 24h gate at the current time,
// inside it at a receive time 29h ago.
func oldBatch(t *testing.T) []byte {
	return marshal(t, &pb.EventBatch{BatchId: "batch-r", ProducerId: "test", Events: []*pb.Event{{
		EventId: "event-r", RoutingKey: "asset-1", Profile: "synth-small", SchemaVersion: 1,
		EventTimeUnixMs: time.Now().Add(-30 * time.Hour).UnixMilli(),
	}}})
}

func replayRequest(body []byte, keyID string, ts, receivedMs int64, sig string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/v1/batches", bytes.NewReader(body))
	req.Header.Set("Content-Type", protobuf)
	req.Header.Set(hmacauth.ReplayHeaders.KeyID, keyID)
	req.Header.Set(hmacauth.ReplayHeaders.Timestamp, strconv.FormatInt(ts, 10))
	req.Header.Set(hmacauth.ReplayHeaders.Signature, sig)
	req.Header.Set(hmacauth.ReplayReceivedAtHeader, strconv.FormatInt(receivedMs, 10))
	return req
}

func serve(h http.Handler, req *http.Request) *httptest.ResponseRecorder {
	resp := httptest.NewRecorder()
	h.ServeHTTP(resp, req)
	return resp
}

func TestReplayUsesOriginalReceiveTime(t *testing.T) {
	sink := &captureSink{}
	meter, reader := meterReader(t)
	handler := replayIntake(t, sink, meter, true)
	body := oldBatch(t)
	original := time.Now().Add(-29 * time.Hour).UnixMilli()
	now := time.Now().Unix()
	r := receipt(t, serve(handler, replayRequest(body, "replay", now, original,
		hmacauth.SignReplay(replaySecret, now, "POST", "/v1/batches", body, original))))
	if r.Accepted != 1 || r.Rejected != 0 {
		t.Fatalf("receipt %+v: the gate did not use the original receive time", r)
	}
	if got := sink.batches[0].ReceivedAt.UnixMilli(); got != original {
		t.Fatalf("stored ReceivedAt = %d, want %d", got, original)
	}
	var rm metricdata.ResourceMetrics
	mustOK(t, reader.Collect(t.Context(), &rm))
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "http.server.request.duration" {
				continue
			}
			for _, point := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				if point.Sum > 60 {
					t.Fatalf("request duration %fs counts from the original receive time", point.Sum)
				}
			}
			return
		}
	}
	t.Fatal("no request duration recorded")
}

func TestNormalRequestUnchanged(t *testing.T) {
	sink := &captureSink{}
	handler := replayIntake(t, sink, noop.NewMeterProvider().Meter("test"), true)
	before := time.Now()
	r := receipt(t, post(handler, oldBatch(t), protobuf, ""))
	if r.Accepted != 0 || r.Rejected != 1 || sink.batches[0].ReceivedAt.Before(before.Add(-time.Second)) {
		t.Fatalf("normal request: receipt %+v received %v", r, sink.batches[0].ReceivedAt)
	}
}

func TestReplayRejectedOnBadAuthOrParse(t *testing.T) {
	body := oldBatch(t)
	original := time.Now().Add(-29 * time.Hour).UnixMilli()
	now := time.Now().Unix()
	good := hmacauth.SignReplay(replaySecret, now, "POST", "/v1/batches", body, original)
	cases := []struct {
		name    string
		enabled bool
		req     func() *http.Request
		want    int
	}{
		{"replay disabled", false, func() *http.Request { return replayRequest(body, "replay", now, original, good) }, 401},
		{"signature over another received_at", true, func() *http.Request { return replayRequest(body, "replay", now, original+1, good) }, 401},
		{"plain signature", true, func() *http.Request {
			return replayRequest(body, "replay", now, original, hmacauth.Sign(replaySecret, now, "POST", "/v1/batches", body))
		}, 401},
		{"other key id", true, func() *http.Request {
			return replayRequest(body, "other", now, original, hmacauth.SignReplay([]byte("x"), now, "POST", "/v1/batches", body, original))
		}, 401},
		{"stale timestamp", true, func() *http.Request {
			old := now - 3600
			return replayRequest(body, "replay", old, original, hmacauth.SignReplay(replaySecret, old, "POST", "/v1/batches", body, original))
		}, 401},
		{"tampered body", true, func() *http.Request { return replayRequest(append(body, 0), "replay", now, original, good) }, 401},
		{"missing signature", true, func() *http.Request {
			req := replayRequest(body, "replay", now, original, good)
			req.Header.Del(hmacauth.ReplayHeaders.Signature)
			return req
		}, 401},
		{"received_at not a number", true, func() *http.Request {
			req := replayRequest(body, "replay", now, original, good)
			req.Header.Set(hmacauth.ReplayReceivedAtHeader, "+12")
			return req
		}, 400},
		{"received_at missing with other replay headers", true, func() *http.Request {
			req := replayRequest(body, "replay", now, original, good)
			req.Header.Del(hmacauth.ReplayReceivedAtHeader)
			return req
		}, 400},
		{"only received_at", true, func() *http.Request {
			req := httptest.NewRequest(http.MethodPost, "/v1/batches", bytes.NewReader(body))
			req.Header.Set("Content-Type", protobuf)
			req.Header.Set(hmacauth.ReplayReceivedAtHeader, strconv.FormatInt(original, 10))
			return req
		}, 401},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sink := &captureSink{}
			handler := replayIntake(t, sink, noop.NewMeterProvider().Meter("test"), c.enabled)
			if got := serve(handler, c.req()); got.Code != c.want || len(sink.batches) != 0 {
				t.Fatalf("got HTTP %d (want %d), stored %d: %s", got.Code, c.want, len(sink.batches), got.Body)
			}
		})
	}
}

func TestLeaseGateRejectsWith503(t *testing.T) {
	sink := &captureSink{}
	h := intake(t, sink, 4)
	h.SetReady(true)
	closed := errors.New("site lease renewal is too old")
	h.SetGate(func(context.Context) error { return closed })
	result := post(h, marshal(t, sample()), protobuf, "")
	if result.Code != http.StatusServiceUnavailable || result.Header().Get("Retry-After") != "2" {
		t.Fatalf("got HTTP %d %v, want 503 with Retry-After 2", result.Code, result.Header())
	}
	if len(sink.batches) != 0 {
		t.Fatalf("gate must stop the batch before storage, stored %d", len(sink.batches))
	}
	h.SetGate(func(context.Context) error { return nil })
	receipt(t, post(h, marshal(t, sample()), protobuf, ""))
}

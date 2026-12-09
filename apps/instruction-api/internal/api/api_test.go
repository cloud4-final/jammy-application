package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/instruction-api/internal/repo"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/cloud4-final/jammy-application/libs/go/instruction"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const path = "/v1/instructions"

var key = []byte("instruction-test-key")

// fakeStore keeps instructions in memory with the repository's conflict semantics.
type fakeStore struct {
	mu      sync.Mutex
	stored  map[string][32]byte
	epochs  []*int64
	calls   int
	detail  func(id string) (*repo.Detail, error)
	failure error
}

func (f *fakeStore) Submit(_ context.Context, in instruction.Instruction, body []byte, epoch *int64, _, _ string) (repo.Receipt, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.epochs = append(f.epochs, epoch)
	if f.failure != nil {
		return repo.Receipt{}, false, f.failure
	}
	if f.stored == nil {
		f.stored = map[string][32]byte{}
	}
	receipt := repo.Receipt{InstructionID: in.ID, Status: "accepted", ReceivedAt: "2026-11-23T01:00:00+00:00"}
	hash, exists := f.stored[in.ID]
	if !exists {
		f.stored[in.ID] = sha256.Sum256(body)
		return receipt, true, nil
	}
	if hash != sha256.Sum256(body) {
		return repo.Receipt{}, false, repo.ErrConflict
	}
	return receipt, false, nil
}

func (f *fakeStore) Detail(_ context.Context, id string) (*repo.Detail, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.failure != nil {
		return nil, f.failure
	}
	if f.detail != nil {
		return f.detail(id)
	}
	if _, ok := f.stored[id]; !ok {
		return nil, nil
	}
	return &repo.Detail{Receipt: repo.Receipt{InstructionID: id}, Commands: []repo.Command{}}, nil
}

func newHandler(t *testing.T, store Store, maxBody int64) *Handler {
	t.Helper()
	h, err := New(hmacauth.New(map[string][]byte{"k": key}, 300), store, Options{MaxBody: maxBody}, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func body(changes map[string]any) []byte {
	fields := map[string]any{
		"instruction_id":      fmt.Sprintf("inst-%d", time.Now().UnixNano()),
		"target_reduction_kw": "12.500",
		"valid_from":          "2026-11-23T01:00:00Z",
		"valid_until":         "2026-11-23T02:00:00Z",
	}
	for k, v := range changes {
		fields[k] = v
	}
	data, _ := json.Marshal(fields)
	return data
}

type opts struct {
	method, path, key, signature, epoch string
	offset                              int64
	setEpoch                            bool
}

func signedRequest(data []byte, o opts) *http.Request {
	if o.method == "" {
		o.method = http.MethodPost
	}
	if o.path == "" {
		o.path = path
	}
	if o.key == "" {
		o.key = "k"
	}
	ts := time.Now().Unix() + o.offset
	if o.signature == "" {
		o.signature = hmacauth.Sign(key, ts, o.method, o.path, data)
	}
	r := httptest.NewRequest(o.method, o.path, bytes.NewReader(data))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Jammy-Key-Id", o.key)
	r.Header.Set("X-Jammy-Timestamp", strconv.FormatInt(ts, 10))
	r.Header.Set("X-Jammy-Signature", o.signature)
	if o.setEpoch {
		r.Header.Set("X-Jammy-Lease-Epoch", o.epoch)
	}
	return r
}

func send(h http.Handler, data []byte, o opts) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, signedRequest(data, o))
	return w
}

func assertProblem(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("status = %d, want %d: %s", w.Code, status, w.Body)
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content-type = %q", ct)
	}
	var doc map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc) != 4 || doc["type"] != "https://jammy.dev/problems/"+code || doc["status"] != float64(status) ||
		doc["title"] == nil || doc["detail"] == nil {
		t.Fatalf("unexpected problem %v", doc)
	}
}

func TestHealthRootUnauthenticated(t *testing.T) {
	meter, shutdown, err := obs.Setup("instruction-api", config.Common{SiteID: "test", InstanceID: "i"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })
	h, err := New(hmacauth.New(map[string][]byte{"k": key}, 300), &fakeStore{}, Options{MaxBody: 65536}, meter)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if w.Code != 200 || w.Body.String() != `{"status":"ok"}` {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	metrics := scrape(t)
	for _, line := range strings.Split(metrics, "\n") {
		// Pre-initialised series stay at 0; any other value means the root was counted.
		if strings.HasPrefix(line, "jammy_instruction_requests_total{") && !strings.HasSuffix(line, " 0") {
			t.Fatalf("root health counted as an instruction request: %s", line)
		}
	}
	if !strings.Contains(metrics, `http_route="/"`) {
		t.Fatal("root health missing from HTTP histogram")
	}
}

type failingBody struct{ t *testing.T }

func (b failingBody) Read([]byte) (int, error) {
	b.t.Error("read the body before rejecting the HMAC headers")
	return 0, io.ErrUnexpectedEOF
}

func TestRejectedHeadersDoNotReadBody(t *testing.T) {
	h := newHandler(t, &fakeStore{}, 65536)
	cases := []struct{ header, value, code string }{
		{"X-Jammy-Key-Id", "", "bad_signature"},
		{"X-Jammy-Key-Id", "unknown", "unknown_key"},
		{"X-Jammy-Timestamp", "", "bad_signature"},
		{"X-Jammy-Timestamp", "invalid", "bad_signature"},
		{"X-Jammy-Timestamp", "0", "stale_timestamp"},
		{"X-Jammy-Signature", "", "bad_signature"},
	}
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		for _, c := range cases {
			t.Run(method+" "+c.header+"="+c.value, func(t *testing.T) {
				target := path
				if method == http.MethodGet {
					target = path + "/some-id"
				}
				r := signedRequest(nil, opts{method: method, path: target})
				r.Body = io.NopCloser(failingBody{t})
				r.ContentLength = -1
				if c.value == "" {
					r.Header.Del(c.header)
				} else {
					r.Header.Set(c.header, c.value)
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				assertProblem(t, w, 401, c.code)
				if w.Header().Get("Connection") != "close" {
					t.Fatal("missing Connection: close")
				}
			})
		}
	}
}

// chunkedBody yields one chunk at the limit, one more byte, then fails if read again.
type chunkedBody struct {
	t      *testing.T
	chunks [][]byte
}

func (b *chunkedBody) Read(p []byte) (int, error) {
	if len(b.chunks) == 0 {
		b.t.Error("read another chunk after exceeding the body limit")
		return 0, io.EOF
	}
	n := copy(p, b.chunks[0])
	b.chunks[0] = b.chunks[0][n:]
	if len(b.chunks[0]) == 0 {
		b.chunks = b.chunks[1:]
	}
	return n, nil
}

func TestOversizedBody413(t *testing.T) {
	for _, limit := range []int64{65536, 1024} {
		for _, method := range []string{http.MethodPost, http.MethodGet} {
			for _, chunked := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%d/chunked=%v", method, limit, chunked), func(t *testing.T) {
					store := &fakeStore{}
					h := newHandler(t, store, limit)
					target := path
					if method == http.MethodGet {
						target = path + "/id"
					}
					r := signedRequest(nil, opts{method: method, path: target, signature: strings.Repeat("0", 64)})
					if chunked {
						r.Body = io.NopCloser(&chunkedBody{t: t, chunks: [][]byte{bytes.Repeat([]byte("x"), int(limit)), []byte("x")}})
						r.ContentLength = -1
					} else {
						r.Body = io.NopCloser(failingBody{t})
						r.ContentLength = limit + 1
					}
					w := httptest.NewRecorder()
					h.ServeHTTP(w, r)
					assertProblem(t, w, 413, "payload_too_large")
					if w.Header().Get("Connection") != "close" || store.calls != 0 {
						t.Fatalf("connection=%q store calls=%d", w.Header().Get("Connection"), store.calls)
					}
				})
			}
		}
	}
	// A body exactly at the limit is accepted.
	data := body(nil)
	h := newHandler(t, &fakeStore{}, int64(len(data)))
	if w := send(h, data, opts{}); w.Code != 202 {
		t.Fatalf("body at limit returned %d", w.Code)
	}
}

func TestHMACRejection401(t *testing.T) {
	store := &fakeStore{}
	h := newHandler(t, store, 65536)
	for code, o := range map[string]opts{
		"bad_signature":   {signature: strings.Repeat("0", 64)},
		"stale_timestamp": {offset: -301},
		"unknown_key":     {key: "unknown"},
	} {
		assertProblem(t, send(h, body(nil), o), 401, code)
	}
	if store.calls != 0 {
		t.Fatalf("store called %d times", store.calls)
	}
}

func TestInvalidBody422(t *testing.T) {
	store := &fakeStore{}
	h := newHandler(t, store, 65536)
	for _, change := range []map[string]any{
		{"valid_until": "2026-11-23T01:00:00Z"},
		{"target_reduction_kw": "0.000"},
		{"target_reduction_kw": 12.5},
		{"valid_until": "2026-11-23T02:00:00"},
		{"routing_keys": nil},
	} {
		assertProblem(t, send(h, body(change), opts{}), 422, "invalid_body")
	}
	assertProblem(t, send(h, []byte("{}"), opts{}), 422, "invalid_body")
	if store.calls != 0 {
		t.Fatalf("store called %d times", store.calls)
	}
}

func TestNULRejectedWithoutContactingStore(t *testing.T) {
	store := &fakeStore{}
	h := newHandler(t, store, 65536)
	assertProblem(t, send(h, body(map[string]any{"instruction_id": "bad\x00id"}), opts{}), 422, "invalid_body")
	assertProblem(t, send(h, body(map[string]any{"routing_keys": []string{"bad\x00key"}}), opts{}), 422, "invalid_body")
	assertProblem(t, send(h, nil, opts{method: http.MethodGet, path: path + "/bad%00id"}), 404, "not_found")
	if store.calls != 0 {
		t.Fatalf("store called %d times", store.calls)
	}
}

func TestLeaseEpochHeader(t *testing.T) {
	store := &fakeStore{}
	h := newHandler(t, store, 65536)
	for _, value := range []string{"", "-1", "1.5", "+1", " 1", "9223372036854775808", "12345678901234567890"} {
		assertProblem(t, send(h, body(nil), opts{epoch: value, setEpoch: true}), 400, "bad_request")
	}
	if store.calls != 0 {
		t.Fatalf("store called %d times for invalid epochs", store.calls)
	}
	// The epoch header is not part of the signature.
	for _, value := range []string{"0", "2", "9223372036854775807"} {
		if w := send(h, body(nil), opts{epoch: value, setEpoch: true}); w.Code != 202 {
			t.Fatalf("epoch %s returned %d", value, w.Code)
		}
	}
	if w := send(h, body(nil), opts{}); w.Code != 202 {
		t.Fatalf("no epoch returned %d", w.Code)
	}
	var got []string
	for _, epoch := range store.epochs {
		if epoch == nil {
			got = append(got, "nil")
		} else {
			got = append(got, strconv.FormatInt(*epoch, 10))
		}
	}
	if want := []string{"0", "2", "9223372036854775807", "nil"}; !slices.Equal(got, want) {
		t.Fatalf("epochs = %v, want %v", got, want)
	}
}

func TestStaleEpochMapsTo409(t *testing.T) {
	h := newHandler(t, &fakeStore{failure: repo.ErrStaleEpoch}, 65536)
	assertProblem(t, send(h, body(nil), opts{epoch: "1", setEpoch: true}), 409, "stale_epoch")
}

func TestGetSupportsEscapedIDs(t *testing.T) {
	var seen []string
	store := &fakeStore{detail: func(id string) (*repo.Detail, error) {
		seen = append(seen, id)
		return &repo.Detail{Receipt: repo.Receipt{InstructionID: id}, Commands: []repo.Command{}}, nil
	}}
	server := httptest.NewServer(newHandler(t, store, 65536))
	t.Cleanup(server.Close)
	ids := []string{"control/site-a", "", "with space", "한글-지시", "a%2Fb"}
	for _, id := range ids {
		escaped := path + "/" + url.PathEscape(id)
		ts := time.Now().Unix()
		r, err := http.NewRequest(http.MethodGet, server.URL+escaped, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("X-Jammy-Key-Id", "k")
		r.Header.Set("X-Jammy-Timestamp", strconv.FormatInt(ts, 10))
		r.Header.Set("X-Jammy-Signature", hmacauth.Sign(key, ts, http.MethodGet, escaped, nil))
		resp, err := server.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&doc)
		_ = resp.Body.Close()
		if resp.StatusCode != 200 || doc["instruction_id"] != id {
			t.Fatalf("id %q via %s: %d %v", id, escaped, resp.StatusCode, doc)
		}
	}
	if !slices.Equal(seen, ids) {
		t.Fatalf("store saw %q, want %q", seen, ids)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	h := newHandler(t, &fakeStore{}, 65536)
	for target, allow := range map[string]string{path: "POST", path + "/x": "GET", "/": "GET"} {
		for _, method := range []string{http.MethodPut, http.MethodDelete, http.MethodPatch} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(method, target, nil))
			assertProblem(t, w, 405, "bad_request")
			if w.Header().Get("Allow") != allow {
				t.Fatalf("%s %s Allow = %q, want %q", method, target, w.Header().Get("Allow"), allow)
			}
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v2/other", nil))
	assertProblem(t, w, 404, "not_found")
}

func TestTransportErrorReturnsClientProblem(t *testing.T) {
	store := &fakeStore{}
	h := newHandler(t, store, 65536)
	r := signedRequest(nil, opts{})
	r.Body = io.NopCloser(&erroringBody{})
	r.ContentLength = -1
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	assertProblem(t, w, 400, "bad_request")

	r = signedRequest(nil, opts{})
	r.RequestURI = path + "\xff"
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	assertProblem(t, w, 401, "bad_signature")
	if store.calls != 0 {
		t.Fatalf("store called %d times", store.calls)
	}
}

type erroringBody struct{}

func (erroringBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestSignatureUsesRawPathWithoutQuery(t *testing.T) {
	h := newHandler(t, &fakeStore{}, 65536)
	data := body(nil)
	ts := time.Now().Unix()
	r := httptest.NewRequest(http.MethodPost, path+"?debug=1", bytes.NewReader(data))
	r.Header.Set("X-Jammy-Key-Id", "k")
	r.Header.Set("X-Jammy-Timestamp", strconv.FormatInt(ts, 10))
	r.Header.Set("X-Jammy-Signature", hmacauth.Sign(key, ts, http.MethodPost, path, data))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 202 {
		t.Fatalf("got %d", w.Code)
	}
}

func TestStoreFailures(t *testing.T) {
	h := newHandler(t, &fakeStore{failure: context.DeadlineExceeded}, 65536)
	assertProblem(t, send(h, body(nil), opts{}), 503, "unavailable")
	assertProblem(t, send(h, nil, opts{method: http.MethodGet, path: path + "/x"}), 503, "unavailable")

	panicking := newHandler(t, &fakeStore{detail: func(string) (*repo.Detail, error) { panic("boom") }}, 65536)
	assertProblem(t, send(panicking, nil, opts{method: http.MethodGet, path: path + "/x"}), 500, "unavailable")
}

func TestPanicLogsValueAndStack(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	panicking := newHandler(t, &fakeStore{detail: func(string) (*repo.Detail, error) { panic("boom") }}, 65536)
	assertProblem(t, send(panicking, nil, opts{method: http.MethodGet, path: path + "/x"}), 500, "unavailable")
	var entry map[string]any
	if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
		t.Fatalf("log %q: %v", logs.String(), err)
	}
	stack, _ := entry["stack"].(string)
	if entry["panic"] != "boom" || !strings.Contains(stack, "runtime/debug.Stack") {
		t.Fatalf("panic log = %v", entry)
	}
}

func TestResponseJSONShape(t *testing.T) {
	sent := "2026-11-23T01:00:05.000120+00:00"
	store := &fakeStore{detail: func(id string) (*repo.Detail, error) {
		return &repo.Detail{
			Receipt:           repo.Receipt{InstructionID: id, Status: "dispatched", ReceivedAt: "2026-11-23T01:00:00+00:00"},
			TargetReductionKW: "12.500", ValidFrom: "2026-11-23T01:00:00+00:00", ValidUntil: "2026-11-23T02:00:00+00:00",
			Commands: []repo.Command{{CommandID: "c", AssetID: "a<b", ReductionKW: "2.500", Status: "acked", Generation: 1, SentAt: &sent}},
		}, nil
	}}
	w := send(newHandler(t, store, 65536), nil, opts{method: http.MethodGet, path: path + "/x"})
	want := `{"instruction_id":"x","status":"dispatched","received_at":"2026-11-23T01:00:00+00:00",` +
		`"target_reduction_kw":"12.500","valid_from":"2026-11-23T01:00:00+00:00","valid_until":"2026-11-23T02:00:00+00:00",` +
		`"commands":[{"command_id":"c","asset_id":"a<b","reduction_kw":"2.500","status":"acked","generation":1,"epoch":0,` +
		`"sent_at":"2026-11-23T01:00:05.000120+00:00","acked_at":null}]}`
	if w.Code != 200 || w.Body.String() != want || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
}

func scrape(t *testing.T) string {
	t.Helper()
	w := httptest.NewRecorder()
	obs.MetricsHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return w.Body.String()
}

func TestMetricsClosedResults(t *testing.T) {
	meter, shutdown, err := obs.Setup("instruction-api", config.Common{SiteID: "test", InstanceID: "instruction-test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })
	store := &fakeStore{}
	h, err := New(hmacauth.New(map[string][]byte{"k": key}, 300), store, Options{MaxBody: 65536}, meter)
	if err != nil {
		t.Fatal(err)
	}
	data := body(map[string]any{"instruction_id": "metric-secret-id"})
	item := path + "/metric-secret-id"
	for i, o := range []struct {
		data   []byte
		o      opts
		status int
	}{
		{data, opts{}, 202},
		{data, opts{}, 200},
		{append(slices.Clone(data), ' '), opts{}, 409},
		{data, opts{signature: strings.Repeat("0", 64)}, 401},
		{data, opts{offset: -301}, 401},
		{data, opts{key: "unknown"}, 401},
		{[]byte("{}"), opts{}, 422},
		{nil, opts{method: http.MethodGet, path: item}, 200},
		{nil, opts{method: http.MethodGet, path: item, key: "unknown"}, 401},
		{nil, opts{method: http.MethodGet, path: path + "/missing"}, 404},
	} {
		if w := send(h, o.data, o.o); w.Code != o.status {
			t.Fatalf("request %d: got %d, want %d", i, w.Code, o.status)
		}
	}
	store.failure = errors.New("database down")
	if w := send(h, nil, opts{method: http.MethodGet, path: item}); w.Code != 503 {
		t.Fatalf("got %d", w.Code)
	}

	text := scrape(t)
	var buckets []string
	results := map[string]string{}
	resultPattern := regexp.MustCompile(`^jammy_instruction_requests_total\{.*result="([^"]+)".*\} (\S+)`)
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "http_server_request_duration_seconds_bucket{") {
			buckets = append(buckets, line)
		}
		if m := resultPattern.FindStringSubmatch(line); m != nil {
			results[m[1]] = m[2]
		}
	}
	has := func(parts ...string) bool {
		return slices.ContainsFunc(buckets, func(line string) bool {
			for _, part := range parts {
				if !strings.Contains(line, part) {
					return false
				}
			}
			return true
		})
	}
	if !has(`http_route="/v1/instructions"`, `http_request_method="POST"`, `http_response_status_code="202"`) ||
		!has(`http_route="/v1/instructions/{id}"`, `http_request_method="GET"`, `http_response_status_code="503"`) {
		t.Fatalf("missing histogram series:\n%s", strings.Join(buckets, "\n"))
	}
	for _, line := range buckets {
		if !strings.Contains(line, `service="instruction-api"`) || !strings.Contains(line, `site="test"`) ||
			!strings.Contains(line, `instance="instruction-test"`) || strings.Contains(line, "metric-secret-id") {
			t.Fatalf("unexpected bucket labels: %s", line)
		}
	}
	want := map[string]string{"accepted": "1", "existing": "2", "conflict": "1", "unauthorized": "4", "invalid": "1", "not_found": "1", "error": "1", "fenced": "0"}
	if fmt.Sprint(results) != fmt.Sprint(want) {
		t.Fatalf("results = %v, want %v", results, want)
	}
}

func TestMetricsNormalizeUnknownMethod(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	h, err := New(hmacauth.New(map[string][]byte{"k": key}, 300), &fakeStore{}, Options{MaxBody: 65536}, provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	for _, method := range []string{"FOO1", http.MethodGet} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(method, path+"/x", nil))
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	var methods []string
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "http.server.request.duration" {
				continue
			}
			for _, point := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				value, _ := point.Attributes.Value("http.request.method")
				methods = append(methods, value.AsString())
			}
		}
	}
	slices.Sort(methods)
	if fmt.Sprint(methods) != "[GET _OTHER]" {
		t.Fatalf("http.request.method values = %v", methods)
	}
}

func TestServerSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(context.Background())
	})
	store := &fakeStore{}
	h := newHandler(t, store, 65536)
	r := signedRequest(body(nil), opts{})
	r.Header.Set("traceparent", "00-00000000000000000000000000000042-0000000000000023-01")
	h.ServeHTTP(httptest.NewRecorder(), r)
	store.failure = errors.New("down")
	send(h, nil, opts{method: http.MethodGet, path: path + "/x"})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/nowhere", nil))

	spans := recorder.Ended()
	if len(spans) != 3 {
		t.Fatalf("got %d spans", len(spans))
	}
	first := spans[0]
	attrs := map[string]any{}
	for _, kv := range first.Attributes() {
		attrs[string(kv.Key)] = kv.Value.AsInterface()
	}
	if first.Name() != "POST /v1/instructions" || first.SpanKind() != trace.SpanKindServer ||
		first.Parent().SpanID().String() != "0000000000000023" ||
		attrs["http.response.status_code"] != int64(202) || attrs["http.route"] != "/v1/instructions" ||
		attrs["http.request.method"] != "POST" || first.Status().Code == codes.Error {
		t.Fatalf("unexpected span %q %v %v", first.Name(), attrs, first.Status())
	}
	if spans[1].Name() != "GET /v1/instructions/{id}" || spans[1].Status().Code != codes.Error {
		t.Fatalf("unexpected 503 span %q %v", spans[1].Name(), spans[1].Status())
	}
	if spans[2].Name() != "GET" {
		t.Fatalf("unmatched span name %q", spans[2].Name())
	}
}

// Postgres integration tests.

var (
	databaseOnce sync.Once
	databaseURL  string
	databaseErr  error
	cleanupDB    func()
)

func TestMain(m *testing.M) {
	code := m.Run()
	if cleanupDB != nil {
		cleanupDB()
	}
	os.Exit(code)
}

func dockerRun(args ...string) (string, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.Command("docker", args...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker %v: %w: %s", args, err, stderr.String())
	}
	return strings.TrimSpace(stdout.String()), nil
}

// database starts postgres:17.12-trixie once and applies the migrations.
// INSTRUCTION_API_TEST_DATABASE_URL points the tests at an existing empty database instead.
func database(t *testing.T) *pgxpool.Pool {
	t.Helper()
	databaseOnce.Do(func() {
		databaseURL = os.Getenv("INSTRUCTION_API_TEST_DATABASE_URL")
		if databaseURL == "" {
			id, err := dockerRun("run", "-d", "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=test",
				"--tmpfs", "/var/lib/postgresql/data", "postgres:17.12-trixie")
			if err != nil {
				databaseErr = err
				return
			}
			cleanupDB = func() { _, _ = dockerRun("rm", "-f", id) }
			addr, err := dockerRun("port", id, "5432/tcp")
			if err != nil {
				databaseErr = err
				return
			}
			databaseURL = "postgres://postgres:test@" + addr + "/postgres?sslmode=disable"
		}
		pool, err := pgxpool.New(context.Background(), databaseURL)
		if err != nil {
			databaseErr = err
			return
		}
		defer pool.Close()
		deadline := time.Now().Add(60 * time.Second)
		for {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			err = pool.Ping(ctx)
			cancel()
			if err == nil || time.Now().After(deadline) {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if err != nil {
			databaseErr = err
			return
		}
		if _, err := pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS jammy CASCADE"); err != nil {
			databaseErr = err
			return
		}
		migrations, _ := filepath.Glob(filepath.Join("..", "..", "..", "..", "contracts", "db", "migrations", "*.up.sql"))
		slices.Sort(migrations)
		for _, migration := range migrations {
			sql, err := os.ReadFile(migration)
			if err == nil {
				_, err = pool.Exec(context.Background(), string(sql))
			}
			if err != nil {
				databaseErr = fmt.Errorf("%s: %w", migration, err)
				return
			}
		}
	})
	if databaseErr != nil {
		t.Fatal(databaseErr)
	}
	pool, err := pgxpool.New(context.Background(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func dbHandler(t *testing.T, siteID string) (*Handler, *pgxpool.Pool) {
	pool := database(t)
	return newHandler(t, repo.New(pool, siteID, false, nil), 65536), pool
}

func TestNew202(t *testing.T) {
	h, pool := dbHandler(t, "a")
	data := body(nil)
	w := send(h, data, opts{})
	if w.Code != 202 {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	var receipt map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &receipt); err != nil {
		t.Fatal(err)
	}
	var in map[string]any
	_ = json.Unmarshal(data, &in)
	if len(receipt) != 3 || receipt["instruction_id"] != in["instruction_id"] || receipt["status"] != "accepted" ||
		!regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{6})?\+00:00$`).MatchString(receipt["received_at"].(string)) {
		t.Fatalf("unexpected receipt %v", receipt)
	}
	var stored []byte
	var source, target string
	var epoch *int64
	if err := pool.QueryRow(context.Background(),
		"SELECT body, source, lease_epoch, target_reduction_kw::text FROM jammy.instructions WHERE instruction_id = $1",
		in["instruction_id"]).Scan(&stored, &source, &epoch, &target); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored, data) || source != "https" || epoch != nil || target != "12.500" {
		t.Fatalf("stored %q %s %v %s", stored, source, epoch, target)
	}
}

func TestSameIDSameBody200(t *testing.T) {
	h, pool := dbHandler(t, "a")
	data := body(nil)
	first := send(h, data, opts{})
	var in map[string]any
	_ = json.Unmarshal(data, &in)
	if _, err := pool.Exec(context.Background(),
		"UPDATE jammy.instructions SET status = 'dispatched' WHERE instruction_id = $1", in["instruction_id"]); err != nil {
		t.Fatal(err)
	}
	repeated := send(h, data, opts{})
	want := strings.Replace(first.Body.String(), `"status":"accepted"`, `"status":"dispatched"`, 1)
	if first.Code != 202 || repeated.Code != 200 || repeated.Body.String() != want {
		t.Fatalf("first %d %s, repeated %d %s", first.Code, first.Body, repeated.Code, repeated.Body)
	}
}

func TestSameIDDiffBody409(t *testing.T) {
	h, _ := dbHandler(t, "a")
	data := body(nil)
	if w := send(h, data, opts{}); w.Code != 202 {
		t.Fatalf("got %d", w.Code)
	}
	assertProblem(t, send(h, append(slices.Clone(data), '\n'), opts{}), 409, "conflict")
}

// keyedRequest sends a POST signed with the HMAC key ID keyID and the given Idempotency-Key.
func keyedRequest(h http.Handler, keyID string, data []byte, idempotencyKey string) *httptest.ResponseRecorder {
	r := signedRequest(data, opts{key: keyID})
	r.Header.Set("Idempotency-Key", idempotencyKey)
	return serve(h, r)
}

// receiptID returns the instruction_id of a JSON receipt.
func receiptID(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var receipt map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &receipt); err != nil {
		t.Fatal(err)
	}
	id, _ := receipt["instruction_id"].(string)
	return id
}

// instructionRows counts the instructions stored under any of ids.
func instructionRows(t *testing.T, pool *pgxpool.Pool, ids ...string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		"SELECT count(*) FROM jammy.instructions WHERE instruction_id = ANY($1)", ids).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestInstructionRetryAfterCommitReturnsSameID covers a commit whose response
// is lost, as in EXP-A16: the client never learns the instruction ID, rebuilds
// the body with a new instruction_id and retries with the same Idempotency-Key.
// The retry returns the first instruction and stores nothing.
func TestInstructionRetryAfterCommitReturnsSameID(t *testing.T) {
	h, pool := dbHandler(t, "idem-site")
	idempotencyKey := fmt.Sprintf("idem-%d", time.Now().UnixNano())
	firstID, retryID := idempotencyKey+"-first", idempotencyKey+"-retry"
	// The first attempt commits; the client never reads this response.
	if w := keyedRequest(h, "k", body(map[string]any{"instruction_id": firstID}), idempotencyKey); w.Code != 202 {
		t.Fatalf("first attempt got %d %s", w.Code, w.Body)
	}
	retry := keyedRequest(h, "k", body(map[string]any{"instruction_id": retryID}), idempotencyKey)
	if retry.Code != 200 || receiptID(t, retry) != firstID {
		t.Fatalf("retry got %d %s, want 200 with instruction_id %s", retry.Code, retry.Body, firstID)
	}
	if n := instructionRows(t, pool, firstID, retryID); n != 1 {
		t.Fatalf("instructions rows = %d, want 1", n)
	}
	var storedKeyID, storedKey string
	if err := pool.QueryRow(context.Background(),
		"SELECT idempotency_key_id, idempotency_key FROM jammy.instructions WHERE instruction_id = $1",
		firstID).Scan(&storedKeyID, &storedKey); err != nil || storedKeyID != "k" || storedKey != idempotencyKey {
		t.Fatalf("stored key id = %q, key = %q, err = %v, want %q and %q", storedKeyID, storedKey, err, "k", idempotencyKey)
	}

	t.Run("same key under another HMAC key id is a new instruction", func(t *testing.T) {
		other, err := New(hmacauth.New(map[string][]byte{"k2": key}, 300), repo.New(pool, "idem-site", false, nil),
			Options{MaxBody: 65536}, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		otherID := idempotencyKey + "-other-key-id"
		w := keyedRequest(other, "k2", body(map[string]any{"instruction_id": otherID}), idempotencyKey)
		if w.Code != 202 || receiptID(t, w) != otherID {
			t.Fatalf("other key id got %d %s, want 202 with instruction_id %s", w.Code, w.Body, otherID)
		}
	})
	t.Run("concurrent retries store one instruction", func(t *testing.T) {
		concurrentKey := fmt.Sprintf("idem-concurrent-%d", time.Now().UnixNano())
		ids := []string{concurrentKey + "-a", concurrentKey + "-b"}
		results := make([]*httptest.ResponseRecorder, len(ids))
		var wg sync.WaitGroup
		for i, id := range ids {
			wg.Go(func() { results[i] = keyedRequest(h, "k", body(map[string]any{"instruction_id": id}), concurrentKey) })
		}
		wg.Wait()
		codes := []int{results[0].Code, results[1].Code}
		slices.Sort(codes)
		if !slices.Equal(codes, []int{200, 202}) || receiptID(t, results[0]) != receiptID(t, results[1]) {
			t.Fatalf("concurrent retries got %d %s and %d %s",
				results[0].Code, results[0].Body, results[1].Code, results[1].Body)
		}
		if n := instructionRows(t, pool, ids...); n != 1 {
			t.Fatalf("instructions rows = %d, want 1", n)
		}
	})
	t.Run("malformed key is 400", func(t *testing.T) {
		for _, bad := range []string{"", "has space", strings.Repeat("k", 256), "키"} {
			data := body(nil)
			assertProblem(t, keyedRequest(h, "k", data, bad), 400, "bad_request")
			if n := countInstructions(t, pool, data); n != 0 {
				t.Fatalf("malformed key %q stored %d rows", bad, n)
			}
		}
	})
}

// TestInstructionRetryAcrossSitesReturnsSameID: the first attempt commits at
// site A; the client retries at site B after a site switch, with the same HMAC
// key id and Idempotency-Key and a rebuilt body. Both sites share the
// replicated DB, so B returns A's instruction and stores nothing.
func TestInstructionRetryAcrossSitesReturnsSameID(t *testing.T) {
	siteA, pool := dbHandler(t, "idem-site-a")
	siteB, _ := dbHandler(t, "idem-site-b")
	idempotencyKey := fmt.Sprintf("idem-cross-%d", time.Now().UnixNano())
	firstID, retryID := idempotencyKey+"-first", idempotencyKey+"-retry"
	if w := keyedRequest(siteA, "k", body(map[string]any{"instruction_id": firstID}), idempotencyKey); w.Code != 202 {
		t.Fatalf("first attempt at site A got %d %s", w.Code, w.Body)
	}
	retry := keyedRequest(siteB, "k", body(map[string]any{"instruction_id": retryID}), idempotencyKey)
	if retry.Code != 200 || receiptID(t, retry) != firstID {
		t.Fatalf("retry at site B got %d %s, want 200 with instruction_id %s", retry.Code, retry.Body, firstID)
	}
	if n := instructionRows(t, pool, firstID, retryID); n != 1 {
		t.Fatalf("instructions rows = %d, want 1", n)
	}
}

func TestLeaseEpochPersistedAndStaleRejected(t *testing.T) {
	h, pool := dbHandler(t, "epoch-site")
	if _, err := pool.Exec(context.Background(),
		"INSERT INTO jammy.site_lease_state VALUES ('epoch-site', true, 2, false, now())"); err != nil {
		t.Fatal(err)
	}
	data := body(nil)
	assertProblem(t, send(h, data, opts{epoch: "1", setEpoch: true}), 409, "stale_epoch")
	w := send(h, data, opts{epoch: "2", setEpoch: true})
	if w.Code != 202 {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	if again := send(h, data, opts{epoch: "3", setEpoch: true}); again.Code != 200 {
		t.Fatalf("replay got %d", again.Code)
	}
	assertProblem(t, send(h, data, opts{epoch: "1", setEpoch: true}), 409, "stale_epoch")
	var in map[string]any
	_ = json.Unmarshal(data, &in)
	var epoch int64
	if err := pool.QueryRow(context.Background(),
		"SELECT lease_epoch FROM jammy.instructions WHERE instruction_id = $1", in["instruction_id"]).Scan(&epoch); err != nil {
		t.Fatal(err)
	}
	if epoch != 2 {
		t.Fatalf("lease_epoch = %d, want 2", epoch)
	}
	// Another site without a lease row accepts any epoch.
	other, _ := dbHandler(t, "no-lease-row")
	if w := send(other, body(nil), opts{epoch: "0", setEpoch: true}); w.Code != 202 {
		t.Fatalf("site without lease row got %d", w.Code)
	}
}

// TestSubmitQueryTimeout holds the lease row lock in another transaction, so the
// FOR SHARE read in Submit waits until repo.QueryTimeout ends it.
func TestSubmitQueryTimeout(t *testing.T) {
	pool := database(t)
	if _, err := pool.Exec(context.Background(),
		"INSERT INTO jammy.site_lease_state VALUES ('timeout-site', true, 1, false, now())"); err != nil {
		t.Fatal(err)
	}
	lock, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lock.Rollback(context.Background()) })
	if _, err := lock.Exec(context.Background(),
		"SELECT 1 FROM jammy.site_lease_state WHERE site_id = 'timeout-site' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	data := body(nil)
	in, err := instruction.Parse(data, DefaultIDFields)
	if err != nil {
		t.Fatal(err)
	}
	epoch := int64(1)
	started := time.Now()
	_, _, err = repo.New(pool, "timeout-site", false, nil).Submit(context.Background(), in, data, &epoch, "", "")
	if elapsed := time.Since(started); err == nil || elapsed > repo.QueryTimeout+time.Second {
		t.Fatalf("Submit returned %v after %s", err, elapsed)
	}
}

func TestGetStatusReturnsCommands(t *testing.T) {
	h, pool := dbHandler(t, "a")
	id := fmt.Sprintf("status/한글 %d", time.Now().UnixNano())
	if w := send(h, body(map[string]any{"instruction_id": id}), opts{}); w.Code != 202 {
		t.Fatalf("got %d", w.Code)
	}
	for _, asset := range []string{"solar-b", "solar-a"} {
		if _, err := pool.Exec(context.Background(), `
			INSERT INTO jammy.commands (command_id, instruction_id, asset_id, reduction_kw, generation, epoch, status)
			VALUES (gen_random_uuid(), $1, $2, 2.5, 1, 0, 'pending')`, id, asset); err != nil {
			t.Fatal(err)
		}
	}
	itemPath := path + "/" + url.PathEscape(id)
	assertProblem(t, send(h, nil, opts{method: http.MethodGet, path: itemPath, key: "invalid"}), 401, "unknown_key")
	w := send(h, nil, opts{method: http.MethodGet, path: itemPath})
	if w.Code != 200 {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	keyOrder := regexp.MustCompile(`^\{"instruction_id":.*,"status":.*,"received_at":.*,"target_reduction_kw":"12.500","valid_from":"2026-11-23T01:00:00\+00:00","valid_until":"2026-11-23T02:00:00\+00:00","commands":\[`)
	if !keyOrder.MatchString(w.Body.String()) {
		t.Fatalf("unexpected document %s", w.Body)
	}
	var doc repo.Detail
	if err := json.Unmarshal(w.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.InstructionID != id || len(doc.Commands) != 2 || doc.Commands[0].AssetID != "solar-a" || doc.Commands[1].AssetID != "solar-b" {
		t.Fatalf("unexpected detail %+v", doc)
	}
	for _, command := range doc.Commands {
		if command.ReductionKW != "2.500" || command.SentAt != nil || command.AckedAt != nil || command.Generation != 1 ||
			!regexp.MustCompile(`^[0-9a-f-]{36}$`).MatchString(command.CommandID) {
			t.Fatalf("unexpected command %+v", command)
		}
	}
	if !strings.Contains(w.Body.String(), `"sent_at":null,"acked_at":null`) {
		t.Fatalf("null times not rendered: %s", w.Body)
	}
	assertProblem(t, send(h, nil, opts{method: http.MethodGet, path: path + "/missing-id"}), 404, "not_found")

	// An instruction without commands renders an empty array.
	empty := fmt.Sprintf("empty-%d", time.Now().UnixNano())
	send(h, body(map[string]any{"instruction_id": empty}), opts{})
	if w := send(h, nil, opts{method: http.MethodGet, path: path + "/" + empty}); !strings.HasSuffix(w.Body.String(), `"commands":[]}`) {
		t.Fatalf("empty commands rendered as %s", w.Body)
	}
}

func TestAcceptP99(t *testing.T) {
	h, _ := dbHandler(t, "a")
	samples := make([]time.Duration, 0, 200)
	for range 200 {
		data := body(nil)
		started := time.Now()
		if w := send(h, data, opts{}); w.Code != 202 {
			t.Fatalf("got %d", w.Code)
		}
		samples = append(samples, time.Since(started))
	}
	slices.Sort(samples)
	if p99 := samples[197]; p99 >= time.Second {
		t.Fatalf("p99 = %s", p99)
	}
}

// PR #25, #27 and #34 behavior.

func TestRoutingKeyNULRejected(t *testing.T) {
	store := &fakeStore{}
	h := newHandler(t, store, 65536)
	data := body(map[string]any{"routing_keys": []string{"solar-1", "bad\x00key"}})
	assertProblem(t, send(h, data, opts{}), 422, "invalid_body")
	if store.calls != 0 {
		t.Fatalf("store called %d times", store.calls)
	}
	pool := database(t)
	for _, enabled := range []bool{true, false} {
		h := newHandler(t, repo.New(pool, "a", enabled, nil), 65536)
		assertProblem(t, send(h, data, opts{}), 422, "invalid_body")
	}
}

func TestControlEventRecordedOnInsertOnly(t *testing.T) {
	pool := database(t)
	for _, enabled := range []bool{true, false} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			h := newHandler(t, repo.New(pool, "a", enabled, nil), 65536)
			id := fmt.Sprintf("event-%t-%d", enabled, time.Now().UnixNano())
			data := body(map[string]any{"instruction_id": id, "routing_keys": []string{"solar-1"}})
			if w := send(h, data, opts{epoch: "7", setEpoch: true}); w.Code != 202 {
				t.Fatalf("new got %d %s", w.Code, w.Body)
			}
			if w := send(h, data, opts{}); w.Code != 200 {
				t.Fatalf("replay got %d %s", w.Code, w.Body)
			}
			conflicting := body(map[string]any{"instruction_id": id, "target_reduction_kw": "1.000"})
			assertProblem(t, send(h, conflicting, opts{}), 409, "conflict")

			rows, err := pool.Query(context.Background(), `
				SELECT event_type, site_id, generation, epoch, data
				FROM jammy.control_events WHERE instruction_id = $1 ORDER BY seq`, id)
			if err != nil {
				t.Fatal(err)
			}
			type event struct {
				Type, Site        string
				Generation, Epoch *int64
				Data              map[string]any
			}
			var events []event
			for rows.Next() {
				var e event
				if err := rows.Scan(&e.Type, &e.Site, &e.Generation, &e.Epoch, &e.Data); err != nil {
					t.Fatal(err)
				}
				events = append(events, e)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if !enabled {
				if len(events) != 0 {
					t.Fatalf("events written while disabled: %+v", events)
				}
				return
			}
			digest := sha256.Sum256(data)
			want := map[string]any{
				"status": "accepted", "source": "https", "target_reduction_kw": "12.500",
				"valid_from": "2026-11-23T01:00:00.000Z", "valid_until": "2026-11-23T02:00:00.000Z",
				"routing_keys": []any{"solar-1"}, "body_sha256": hex.EncodeToString(digest[:]),
			}
			if len(events) != 1 || events[0].Type != "instruction.received" || events[0].Site != "a" ||
				events[0].Generation != nil || events[0].Epoch == nil || *events[0].Epoch != 7 ||
				fmt.Sprint(events[0].Data) != fmt.Sprint(want) {
				t.Fatalf("events = %+v, want one with data %v", events, want)
			}
		})
	}
	// Without routing_keys the event carries a JSON null, as in the Python service.
	h := newHandler(t, repo.New(pool, "a", true, nil), 65536)
	id := fmt.Sprintf("event-null-%d", time.Now().UnixNano())
	if w := send(h, body(map[string]any{"instruction_id": id}), opts{}); w.Code != 202 {
		t.Fatalf("got %d", w.Code)
	}
	var keys *string
	var epoch *int64
	if err := pool.QueryRow(context.Background(),
		"SELECT jsonb_typeof(data->'routing_keys'), epoch FROM jammy.control_events WHERE instruction_id = $1", id,
	).Scan(&keys, &epoch); err != nil {
		t.Fatal(err)
	}
	if keys == nil || *keys != "null" || epoch != nil {
		t.Fatalf("routing_keys = %v, epoch = %v", keys, epoch)
	}
}

func countInstructions(t *testing.T, pool *pgxpool.Pool, data []byte) int {
	t.Helper()
	var in map[string]any
	_ = json.Unmarshal(data, &in)
	var count int
	if err := pool.QueryRow(context.Background(),
		"SELECT count(*) FROM jammy.instructions WHERE instruction_id = $1", in["instruction_id"]).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func TestWriteFence503(t *testing.T) {
	pool := database(t)
	ctx := context.Background()
	t.Run("no fresh lease", func(t *testing.T) {
		if _, err := pool.Exec(ctx, "DELETE FROM jammy.site_lease_state WHERE site_id = 'fenced'"); err != nil {
			t.Fatal(err)
		}
		h := newHandler(t, repo.New(pool, "fenced", false, leasefence.New("fenced", 10*time.Second)), 65536)
		data := body(nil)
		assertProblem(t, send(h, data, opts{}), 503, "unavailable")
		if n := countInstructions(t, pool, data); n != 0 {
			t.Fatalf("fenced write stored %d rows", n)
		}
		if _, err := pool.Exec(ctx, "INSERT INTO jammy.site_lease_state VALUES ('fenced', true, 1, false, now())"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1100 * time.Millisecond) // The fence caches a refusal for one second.
		if w := send(h, data, opts{}); w.Code != 202 {
			t.Fatalf("got %d %s", w.Code, w.Body)
		}
	})
	t.Run("lease lost before commit", func(t *testing.T) {
		if _, err := pool.Exec(ctx, "INSERT INTO jammy.site_lease_state VALUES ('lost', true, 1, false, now())"); err != nil {
			t.Fatal(err)
		}
		// The trigger fences the site inside the insert transaction, so only the
		// check before commit sees it.
		if _, err := pool.Exec(ctx, `
			CREATE FUNCTION jammy.test_lose_lease() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				IF NEW.instruction_id LIKE 'fence-lost-%' THEN
					UPDATE jammy.site_lease_state SET fenced = true WHERE site_id = 'lost';
				END IF;
				RETURN NEW;
			END $$;
			CREATE TRIGGER test_lose_lease AFTER INSERT ON jammy.instructions
				FOR EACH ROW EXECUTE FUNCTION jammy.test_lose_lease()`); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = pool.Exec(ctx, `DROP TRIGGER test_lose_lease ON jammy.instructions;
				DROP FUNCTION jammy.test_lose_lease()`)
		})
		h := newHandler(t, repo.New(pool, "lost", true, leasefence.New("lost", 10*time.Second)), 65536)
		data := body(map[string]any{"instruction_id": fmt.Sprintf("fence-lost-%d", time.Now().UnixNano())})
		assertProblem(t, send(h, data, opts{}), 503, "unavailable")
		var events int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM jammy.control_events WHERE site_id = 'lost'").Scan(&events); err != nil {
			t.Fatal(err)
		}
		var fenced bool
		if err := pool.QueryRow(ctx, "SELECT fenced FROM jammy.site_lease_state WHERE site_id = 'lost'").Scan(&fenced); err != nil {
			t.Fatal(err)
		}
		if n := countInstructions(t, pool, data); n != 0 || events != 0 || fenced {
			t.Fatalf("rows = %d, events = %d, fenced = %v: the transaction was not rolled back", n, events, fenced)
		}
	})
	t.Run("unit", func(t *testing.T) {
		h := newHandler(t, &fakeStore{failure: fmt.Errorf("wrapped: %w", leasefence.ErrFenced)}, 65536)
		assertProblem(t, send(h, body(nil), opts{}), 503, "unavailable")
	})
}

// customRequest signs a POST with the given header names.
func customRequest(target string, data []byte, names hmacauth.Headers, extra map[string]string) *http.Request {
	ts := time.Now().Unix()
	r := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(data))
	r.Header.Set(names.KeyID, "k")
	r.Header.Set(names.Timestamp, strconv.FormatInt(ts, 10))
	r.Header.Set(names.Signature, hmacauth.Sign(key, ts, http.MethodPost, target, data))
	for name, value := range extra {
		r.Header.Set(name, value)
	}
	return r
}

func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestCustomHMACHeaders(t *testing.T) {
	names := hmacauth.Headers{KeyID: "X-Custom-Key", Timestamp: "X-Custom-Ts", Signature: "X-Custom-Sig"}
	auth := hmacauth.New(map[string][]byte{"k": key}, 300).WithHeaders(names)
	store := &fakeStore{}
	h, err := New(auth, store, Options{
		MaxBody: 65536, EpochHeaders: []string{"X-Custom-Epoch"},
		IDFields: []string{"command_id", "instruction_id"}, PostPaths: []string{"/ingest/cmd"},
	}, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	cid := fmt.Sprintf("cmd-%d", time.Now().UnixNano())
	data := body(map[string]any{"command_id": cid})
	w := serve(h, customRequest("/ingest/cmd", data, names, map[string]string{"X-Custom-Epoch": "3"}))
	var receipt map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &receipt)
	if w.Code != 202 || receipt["instruction_id"] != cid {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	if len(store.epochs) != 1 || store.epochs[0] == nil || *store.epochs[0] != 3 {
		t.Fatalf("epochs = %v", store.epochs)
	}
	// Default header names no longer authenticate.
	assertProblem(t, send(h, data, opts{path: "/ingest/cmd"}), 401, "bad_signature")
	// Unconfigured paths are not routes.
	for _, target := range []string{"/commands", collection} {
		assertProblem(t, serve(h, customRequest(target, data, names, nil)), 404, "not_found")
	}
	// The default epoch header is ignored once LEASE_EPOCH_HEADER is set.
	if w := serve(h, customRequest("/ingest/cmd", body(nil), names, map[string]string{"X-Jammy-Lease-Epoch": "bad"})); w.Code != 202 {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	// Rejected custom headers stop before the body is read.
	r := customRequest("/ingest/cmd", nil, names, map[string]string{"X-Custom-Key": "unknown"})
	r.Body = io.NopCloser(failingBody{t})
	assertProblem(t, serve(h, r), 401, "unknown_key")
}

func TestLeaseEpochHeaderPriority(t *testing.T) {
	store := &fakeStore{}
	h := newHandler(t, store, 65536)
	for _, headers := range []map[string]string{
		{"X-Lease-Epoch": "11"},
		{"X-Jammy-Lease-Epoch": "12", "X-Lease-Epoch": "10"},
	} {
		if w := serve(h, customRequest(collection, body(nil), hmacauth.DefaultHeaders, headers)); w.Code != 202 {
			t.Fatalf("%v: got %d %s", headers, w.Code, w.Body)
		}
	}
	// The first configured header that is present wins, even when it is invalid.
	assertProblem(t, serve(h, customRequest(collection, body(nil), hmacauth.DefaultHeaders,
		map[string]string{"X-Jammy-Lease-Epoch": "", "X-Lease-Epoch": "10"})), 400, "bad_request")
	var got []int64
	for _, epoch := range store.epochs {
		got = append(got, *epoch)
	}
	if !slices.Equal(got, []int64{11, 12}) {
		t.Fatalf("epochs = %v", got)
	}
}

func TestInstructionIDFieldMapping(t *testing.T) {
	store := &fakeStore{}
	h := newHandler(t, store, 65536)
	cid := fmt.Sprintf("cmd-%d", time.Now().UnixNano())
	data := body(map[string]any{"command_id": cid})
	var in map[string]any
	_ = json.Unmarshal(data, &in)
	// instruction_id precedes command_id in the default INSTRUCTION_ID_FIELD.
	w := send(h, data, opts{})
	if w.Code != 202 || !strings.Contains(w.Body.String(), `"instruction_id":"`+in["instruction_id"].(string)+`"`) {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	delete(in, "instruction_id")
	onlyCommand, _ := json.Marshal(in)
	w = send(h, onlyCommand, opts{})
	if w.Code != 202 || !strings.Contains(w.Body.String(), `"instruction_id":"`+cid+`"`) {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	in["command_id"] = "bad\x00id"
	nul, _ := json.Marshal(in)
	assertProblem(t, send(h, nul, opts{}), 422, "invalid_body")

	strict, err := New(hmacauth.New(map[string][]byte{"k": key}, 300), store,
		Options{MaxBody: 65536, IDFields: []string{"command_id"}}, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	// Without instruction_id in INSTRUCTION_ID_FIELD an instruction_id-only body is invalid.
	assertProblem(t, send(strict, body(nil), opts{}), 422, "invalid_body")
}

func TestPostPathsRouting(t *testing.T) {
	h := newHandler(t, &fakeStore{}, 65536)
	for _, target := range DefaultPostPaths {
		if w := send(h, body(nil), opts{path: target}); w.Code != 202 {
			t.Fatalf("%s: got %d %s", target, w.Code, w.Body)
		}
		w := serve(h, httptest.NewRequest(http.MethodPut, target, nil))
		assertProblem(t, w, 405, "bad_request")
		if w.Header().Get("Allow") != "POST" {
			t.Fatalf("%s Allow = %q", target, w.Header().Get("Allow"))
		}
	}
}

// TestAWSRouterDefaults ports test_aws_command_router_defaults_epoch_command_id_and_commands_route.
func TestAWSRouterDefaults(t *testing.T) {
	h, pool := dbHandler(t, "aws-compat")
	if _, err := pool.Exec(context.Background(), `INSERT INTO jammy.site_lease_state VALUES ('aws-compat', true, 11, false, now())
		ON CONFLICT (site_id) DO UPDATE SET epoch = EXCLUDED.epoch`); err != nil {
		t.Fatal(err)
	}
	command := func(id string) []byte {
		data, _ := json.Marshal(map[string]any{
			"command_id": id, "target_reduction_kw": "12.500",
			"valid_from": "2026-11-23T01:00:00Z", "valid_until": "2026-11-23T02:00:00Z",
		})
		return data
	}
	post := func(data []byte, headers map[string]string) *httptest.ResponseRecorder {
		return serve(h, customRequest("/commands", data, hmacauth.DefaultHeaders, headers))
	}
	cid := fmt.Sprintf("aws-%d", time.Now().UnixNano())
	created := post(command(cid), map[string]string{"X-Lease-Epoch": "11"})
	if created.Code != 202 || !strings.Contains(created.Body.String(), `"instruction_id":"`+cid+`"`) {
		t.Fatalf("got %d %s", created.Code, created.Body)
	}
	if w := post(command(cid), map[string]string{"X-Lease-Epoch": "11"}); w.Code != 200 {
		t.Fatalf("duplicate got %d", w.Code)
	}
	second := command(cid + "-2")
	assertProblem(t, post(second, map[string]string{"X-Lease-Epoch": "10"}), 409, "stale_epoch")
	if w := post(second, map[string]string{"X-Jammy-Lease-Epoch": "11", "X-Lease-Epoch": "10"}); w.Code != 202 {
		t.Fatalf("precedence got %d %s", w.Code, w.Body)
	}
	assertProblem(t, post(command("bad\x00id"), map[string]string{"X-Lease-Epoch": "11"}), 422, "invalid_body")
}

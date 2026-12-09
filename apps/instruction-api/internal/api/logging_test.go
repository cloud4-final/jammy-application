package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// captureLogs routes the default slog logger to a buffer at Debug level.
func captureLogs(t *testing.T) func() []map[string]any {
	t.Helper()
	var buffer bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buffer, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return func() []map[string]any {
		var entries []map[string]any
		for _, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
			if line == "" {
				continue
			}
			var entry map[string]any
			if err := json.Unmarshal([]byte(line), &entry); err != nil {
				t.Fatalf("log line %q: %v", line, err)
			}
			entries = append(entries, entry)
		}
		return entries
	}
}

func requestResults(t *testing.T, reader sdkmetric.Reader) map[string]int64 {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	results := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "jammy_instruction_requests" {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				value, _ := point.Attributes.Value("result")
				results[value.AsString()] += point.Value
			}
		}
	}
	return results
}

func TestFencedWriteCountsFencedAndLogsRateLimited(t *testing.T) {
	logs := captureLogs(t)
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	store := &fakeStore{failure: fmt.Errorf("wrapped: %w", leasefence.ErrFenced)}
	h, err := New(hmacauth.New(map[string][]byte{"k": key}, 300), store, Options{MaxBody: 65536}, provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	fencedLogs := func() int {
		n := 0
		for _, entry := range logs() {
			if entry["msg"] == "Instruction write fenced" {
				if entry["level"] != "WARN" {
					t.Fatalf("level = %v", entry["level"])
				}
				n++
			}
		}
		return n
	}
	for range 3 {
		assertProblem(t, send(h, body(nil), opts{}), 503, "unavailable")
	}
	if got := fencedLogs(); got != 1 {
		t.Fatalf("fenced logs after 3 requests = %d, want 1 (first only)", got)
	}
	for range fencedLogEvery - 3 {
		send(h, body(nil), opts{})
	}
	if got := fencedLogs(); got != 1 {
		t.Fatalf("fenced logs after %d requests = %d, want 1", fencedLogEvery, got)
	}
	send(h, body(nil), opts{}) // request fencedLogEvery+1 logs again
	if got := fencedLogs(); got != 2 {
		t.Fatalf("fenced logs after %d requests = %d, want 2", fencedLogEvery+1, got)
	}
	// A successful write ends the fenced period; the next fence logs again.
	store.mu.Lock()
	store.failure = nil
	store.mu.Unlock()
	if w := send(h, body(nil), opts{}); w.Code != 202 {
		t.Fatalf("got %d", w.Code)
	}
	store.mu.Lock()
	store.failure = leasefence.ErrFenced
	store.mu.Unlock()
	send(h, body(nil), opts{})
	if got := fencedLogs(); got != 3 {
		t.Fatalf("fenced logs after transition = %d, want 3", got)
	}
	results := requestResults(t, reader)
	if results["fenced"] != int64(fencedLogEvery+2) || results["error"] != 0 {
		t.Fatalf("results = %v", results)
	}
	// A database failure stays result=error.
	store.mu.Lock()
	store.failure = errors.New("database down")
	store.mu.Unlock()
	send(h, body(nil), opts{})
	if results := requestResults(t, reader); results["error"] != 1 {
		t.Fatalf("results = %v", results)
	}
}

func TestRequestResultsPreinitialisedToZero(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	if _, err := New(hmacauth.New(map[string][]byte{"k": key}, 300), &fakeStore{}, Options{MaxBody: 65536}, provider.Meter("test")); err != nil {
		t.Fatal(err)
	}
	results := requestResults(t, reader)
	for _, label := range []string{"existing", "accepted", "unauthorized", "not_found", "conflict", "invalid", "error", "fenced"} {
		if value, ok := results[label]; !ok || value != 0 {
			t.Fatalf("result %q = %v (present %v), want 0", label, value, ok)
		}
	}
}

func find(entries []map[string]any, msg string) map[string]any {
	for _, entry := range entries {
		if entry["msg"] == msg {
			return entry
		}
	}
	return nil
}

func TestAuthFailureLogsKeyIDOnlyWhenConfigured(t *testing.T) {
	logs := captureLogs(t)
	h := newHandler(t, &fakeStore{}, 65536)
	badSignature := strings.Repeat("0", 64)
	send(h, body(nil), opts{signature: badSignature})
	entry := find(logs(), "Instruction request unauthorized")
	if entry == nil || entry["level"] != "WARN" || entry["reason"] != "bad_signature" || entry["key_id"] != "k" {
		t.Fatalf("bad signature log = %v", entry)
	}
	send(h, body(nil), opts{key: "attacker-guess"})
	var unknown map[string]any
	for _, e := range logs() {
		if e["reason"] == "unknown_key" {
			unknown = e
		}
	}
	if unknown == nil || unknown["level"] != "WARN" || unknown["key_known"] != false {
		t.Fatalf("unknown key log = %v", unknown)
	}
	if _, present := unknown["key_id"]; present {
		t.Fatalf("unknown key_id logged: %v", unknown)
	}
	send(h, body(nil), opts{offset: -301})
	var stale map[string]any
	for _, e := range logs() {
		if e["reason"] == "stale_timestamp" {
			stale = e
		}
	}
	if stale == nil || stale["level"] != "WARN" {
		t.Fatalf("stale log = %v", stale)
	}
	raw := fmt.Sprint(logs())
	if strings.Contains(raw, "attacker-guess") || strings.Contains(raw, badSignature) {
		t.Fatalf("log leaks key guess or signature: %s", raw)
	}
}

func TestAcceptedConflictInvalidLogged(t *testing.T) {
	logs := captureLogs(t)
	h := newHandler(t, &fakeStore{}, 65536)
	data := body(map[string]any{"instruction_id": "log-1"})
	if w := send(h, data, opts{}); w.Code != 202 {
		t.Fatalf("got %d", w.Code)
	}
	accepted := find(logs(), "Instruction accepted")
	if accepted == nil || accepted["level"] != "INFO" || accepted["instruction_id"] != "log-1" || accepted["key_id"] != "k" {
		t.Fatalf("accepted log = %v", accepted)
	}
	send(h, append(append([]byte{}, data...), ' '), opts{})
	rejected := find(logs(), "Instruction rejected")
	if rejected == nil || rejected["level"] != "INFO" || rejected["reason"] != "conflict" || rejected["status"] != float64(http.StatusConflict) {
		t.Fatalf("conflict log = %v", rejected)
	}
	send(h, []byte("{}"), opts{})
	var invalid map[string]any
	for _, e := range logs() {
		if e["msg"] == "Instruction rejected" && e["reason"] == "invalid_body" {
			invalid = e
		}
	}
	if invalid == nil || invalid["status"] != float64(http.StatusUnprocessableEntity) {
		t.Fatalf("invalid log = %v", invalid)
	}
}

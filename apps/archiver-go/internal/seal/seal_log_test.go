package seal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
)

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

func logRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		out = append(out, record)
	}
	return out
}

// sealFixture holds one eligible hour of owner a1 and a later hour that moves
// the watermark past the lateness window.
func sealFixture(t *testing.T, store *memoryObjects) (*Index, time.Time) {
	t.Helper()
	hour := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	for i, at := range []time.Time{hour, hour.Add(time.Hour)} {
		seq := uint64(i + 1)
		manifest := pq.Manifest{Version: 1, Source: "jetstream", FirstSeq: &seq, LastSeq: &seq, Rows: 5,
			SchemaVersion: 1, SHA256: "abc", MinTime: at.Format(pq.Stamp), MaxTime: at.Add(3 * time.Hour).Format(pq.Stamp)}
		raw, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		key := Prefix("solar", at) + "a1-1-1.parquet"
		store.data[key] = []byte("pq")
		store.data[pq.ManifestKey(key)] = raw
	}
	index, err := LoadWithPrefix(t.Context(), store, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	return index, hour
}

func TestFlushSealSuccessLogsAndReports(t *testing.T) {
	store := &memoryObjects{data: make(map[string][]byte)}
	index, hour := sealFixture(t, store)
	var results []string
	index.OnSeal = func(_ context.Context, owner, result string) { results = append(results, owner+":"+result) }
	buf := captureLogs(t)

	if err := index.Flush(t.Context(), "a1", time.Time{}, 10*time.Minute, false); err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0] != "a1:ok" {
		t.Fatalf("OnSeal calls = %v, want [a1:ok]", results)
	}
	sealKey := Prefix("solar", hour) + "_SEALED-a1.json"
	var found map[string]any
	for _, r := range logRecords(t, buf) {
		if r["msg"] == "Hour sealed" {
			found = r
		}
	}
	if found == nil {
		t.Fatalf("no \"Hour sealed\" log; output: %s", buf)
	}
	if found["level"] != "INFO" || found["key"] != sealKey || found["files"] != float64(1) || found["rows"] != float64(5) {
		t.Fatalf("seal log = %v, want INFO key=%s files=1 rows=5", found, sealKey)
	}

	buf.Reset()
	results = nil
	if err := index.Flush(t.Context(), "a1", time.Time{}, 10*time.Minute, false); err != nil {
		t.Fatal(err)
	}
	if len(results) != 0 || strings.Contains(buf.String(), "Hour sealed") {
		t.Fatalf("repeat Flush reported again: results=%v log=%s", results, buf)
	}
}

type failingSealObjects struct{ *memoryObjects }

func (f failingSealObjects) Put(ctx context.Context, key string, body io.ReadSeeker, size int64, contentType string) error {
	if strings.Contains(key, "_SEALED-") {
		return errors.New("put failed")
	}
	return f.memoryObjects.Put(ctx, key, body, size, contentType)
}

func TestFlushSealErrorReports(t *testing.T) {
	base := &memoryObjects{data: make(map[string][]byte)}
	index, _ := sealFixture(t, base)
	index.Store = failingSealObjects{base}
	var results []string
	index.OnSeal = func(_ context.Context, _, result string) { results = append(results, result) }
	buf := captureLogs(t)

	if err := index.Flush(t.Context(), "a1", time.Time{}, 10*time.Minute, false); err == nil {
		t.Fatal("Flush returned nil, want the put error")
	}
	if len(results) != 1 || results[0] != "error" || strings.Contains(buf.String(), "Hour sealed") {
		t.Fatalf("results=%v log=%s, want one error and no sealed log", results, buf)
	}
}

func TestFlushSealConflictReports(t *testing.T) {
	store := &memoryObjects{data: make(map[string][]byte)}
	index, hour := sealFixture(t, store)
	existing, _ := json.Marshal(Document{Files: []string{"elsewhere.parquet"}, Rows: 7})
	store.data[Prefix("solar", hour)+"_SEALED-a1.json"] = existing
	var results []string
	index.OnSeal = func(_ context.Context, _, result string) { results = append(results, result) }
	captureLogs(t)

	if err := index.Flush(t.Context(), "a1", time.Time{}, 10*time.Minute, false); err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0] != "conflict" {
		t.Fatalf("OnSeal calls = %v, want [conflict]", results)
	}
}

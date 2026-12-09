package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// syncBuffer lets the relay goroutines and the test share one log buffer.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) entries(t *testing.T) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(b.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		out = append(out, entry)
	}
	return out
}

func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	logs := &syncBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}

func count(entries []map[string]any, msg string) int {
	n := 0
	for _, e := range entries {
		if e["msg"] == msg {
			n++
		}
	}
	return n
}

func TestRunLogsStreamsReadyAndCursors(t *testing.T) {
	f := setup(t)
	logs := captureLogs(t)
	f.instruction("I-1")
	f.runUntil(f.relay(true), 1, 10*time.Second)
	entries := logs.entries(t)
	if got := count(entries, "evt streams ready"); got != 1 {
		t.Fatalf("evt streams ready logged %d times: %v", got, entries)
	}
	tablesSeen := map[string]bool{}
	for _, e := range entries {
		if e["msg"] == "evt relay cursor" {
			if e["level"] != "INFO" || e["xid"] == nil {
				t.Fatalf("cursor log = %v", e)
			}
			tablesSeen[e["table"].(string)] = true
		}
	}
	if len(tablesSeen) != len(f.conf.Tables) {
		t.Fatalf("cursor logged for %v, want %d tables", tablesSeen, len(f.conf.Tables))
	}
}

func TestPollRecoveryLoggedOnce(t *testing.T) {
	f := setup(t)
	r := f.prepared()
	f.instruction("I-1")
	logs := captureLogs(t)
	spec := f.conf.Tables[0]
	r.afterPublish = func() error { return errors.New("cursor update failed") }
	if _, err := r.Poll(t.Context(), spec); err == nil {
		t.Fatal("expected the hook error")
	}
	r.afterPublish = nil
	f.poll(r, spec.Name, 1)
	f.poll(r, spec.Name, 0)
	entries := logs.entries(t)
	if got := count(entries, "evt relay poll recovered"); got != 1 {
		t.Fatalf("recovered logged %d times: %v", got, entries)
	}
	for _, e := range entries {
		if e["msg"] == "evt relay poll recovered" && (e["level"] != "INFO" || e["table"] != spec.Name) {
			t.Fatalf("recovered log = %v", e)
		}
	}
}

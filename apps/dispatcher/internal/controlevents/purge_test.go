package controlevents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// A failing purge must not block publishing, and must be logged.
func TestPurgeFailureDoesNotBlockPublish(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	pool := newDB(t)
	addEvents(t, pool, 2)
	published := 0
	relay, _ := relayFor(t, pool, fakeJS{publish: func(*nats.Msg) error { published++; return nil }}, "unused", nil)
	now := time.Now()
	relay.now = func() time.Time { return now }
	relay.purgeAt = now
	relay.purge = func(context.Context) error { return errors.New("purge statement timeout") }

	count, err := relay.RunOnce(context.Background())
	if err != nil || count != 2 || published != 2 {
		t.Fatalf("RunOnce = %d, %v; published %d", count, err, published)
	}
	if !relay.purgeAt.After(now) {
		t.Fatal("purgeAt not advanced: purge would retry on every loop")
	}
	var record map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(bytes.SplitN(logs.Bytes(), []byte("\n"), 2)[0]), &record); err != nil {
		t.Fatalf("log %q: %v", logs.String(), err)
	}
	if record["level"] != "WARN" || record["msg"] != "control event purge failed" || record["error"] != "purge statement timeout" {
		t.Fatalf("log %v", record)
	}
}

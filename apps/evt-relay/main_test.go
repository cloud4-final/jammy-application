package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/relay"
	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/tables"
)

var evtVars = []string{
	"EVT_SUBJECT_SITE", "EVT_RELAY_NAME", "EVT_TABLES", "EVT_POLL_INTERVAL", "EVT_STATUS_POLL_INTERVAL",
	"EVT_BATCH_SIZE", "EVT_SUMMARY_LOOKBACK", "EVT_START_MODE", "EVT_CREATE_STREAMS",
	"EVT_STREAM_REPLICAS", "EVT_STREAM_MAX_AGE",
}

func setValid(t *testing.T) {
	t.Helper()
	t.Setenv("SITE_ID", "site-a")
	t.Setenv("DATABASE_URL", "postgres://localhost/jammy")
	t.Setenv("NATS_URL", "nats://localhost:4222")
	for _, name := range evtVars {
		t.Setenv(name, "") // restores the original value after the test
		_ = os.Unsetenv(name)
	}
	t.Setenv("EVT_SUBJECT_SITE", "b")
}

func TestLoadRejectsInvalidNATSURL(t *testing.T) {
	for _, value := range []string{"http://localhost:4222", "nats://bad host:4222"} {
		setValid(t)
		t.Setenv("NATS_URL", value)
		if _, err := load(); err == nil || err.Error() != "invalid NATS_URL" {
			t.Fatalf("NATS_URL=%q: got %v, want invalid NATS_URL", value, err)
		}
	}
}

func TestLoadRequired(t *testing.T) {
	for _, name := range []string{"SITE_ID", "DATABASE_URL", "NATS_URL", "EVT_SUBJECT_SITE"} {
		t.Run(name, func(t *testing.T) {
			setValid(t)
			t.Setenv(name, "")
			_, err := load()
			if err == nil || err.Error() != name+" is required" {
				t.Fatalf("got %v, want %s is required", err, name)
			}
		})
	}
}

func TestLoadDefaults(t *testing.T) {
	setValid(t)
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	r := cfg.relay
	var names []string
	for _, spec := range r.Tables {
		names = append(names, spec.Name)
	}
	want := []string{"instructions", "commands", "compliance", "leader_generation", "site_lease_state", "summary_1m", "incidents"}
	switch {
	case r.Site != "b", r.Name != "evt-relay", !slices.Equal(names, want),
		r.PollInterval != 2*time.Second, r.StatusInterval != 30*time.Second,
		r.BatchSize != 500, r.Lookback != 2*time.Hour, r.StartMode != "all",
		cfg.createStreams, cfg.replicas != 3, cfg.maxAge != 72*time.Hour,
		r.PrepareRetry != 30*time.Second:
		t.Fatalf("unexpected defaults: %+v create=%v replicas=%d maxAge=%s", r, cfg.createStreams, cfg.replicas, cfg.maxAge)
	}
	if !slices.Equal(cfg.classes(), []string{"instruction", "sequence", "status"}) {
		t.Fatalf("classes = %v", cfg.classes())
	}
}

func TestLoadInvalid(t *testing.T) {
	for _, tc := range []struct{ name, value, want string }{
		{"EVT_SUBJECT_SITE", "A", "EVT_SUBJECT_SITE"},
		{"EVT_SUBJECT_SITE", "-a", "EVT_SUBJECT_SITE"},
		{"EVT_RELAY_NAME", "", "EVT_RELAY_NAME"},
		{"EVT_TABLES", "raw_events", "EVT_TABLES"},
		{"EVT_TABLES", "instructions,,commands", "EVT_TABLES"},
		{"EVT_POLL_INTERVAL", "500ms", "EVT_POLL_INTERVAL"},
		{"EVT_POLL_INTERVAL", "0s", "EVT_POLL_INTERVAL"},
		{"EVT_STATUS_POLL_INTERVAL", "0s", "EVT_STATUS_POLL_INTERVAL"},
		{"EVT_BATCH_SIZE", "0", "EVT_BATCH_SIZE must be from 1 to 10000"},
		{"EVT_BATCH_SIZE", "10001", "EVT_BATCH_SIZE must be from 1 to 10000"},
		{"EVT_BATCH_SIZE", "x", "EVT_BATCH_SIZE must be from 1 to 10000"},
		{"EVT_SUMMARY_LOOKBACK", "25h", "EVT_SUMMARY_LOOKBACK"},
		{"EVT_SUMMARY_LOOKBACK", "2", "EVT_SUMMARY_LOOKBACK"},
		{"EVT_START_MODE", "latest", "EVT_START_MODE"},
		{"EVT_CREATE_STREAMS", "yes", "EVT_CREATE_STREAMS"},
		{"EVT_STREAM_REPLICAS", "0", "EVT_STREAM_REPLICAS must be from 1 to 5"},
		{"EVT_STREAM_REPLICAS", "6", "EVT_STREAM_REPLICAS must be from 1 to 5"},
		{"EVT_STREAM_MAX_AGE", "3d", "EVT_STREAM_MAX_AGE"},
	} {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			setValid(t)
			t.Setenv(tc.name, tc.value)
			_, err := load()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q in the error", err, tc.want)
			}
		})
	}
}

func TestLoadSubsetAndOverrides(t *testing.T) {
	setValid(t)
	t.Setenv("EVT_TABLES", "summary_1m,instructions")
	t.Setenv("EVT_SUBJECT_SITE", "b1")
	t.Setenv("EVT_START_MODE", "now")
	t.Setenv("EVT_CREATE_STREAMS", "true")
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.relay.Tables) != 2 || cfg.relay.Tables[0].Name != "instructions" || cfg.relay.Site != "b1" ||
		cfg.relay.StartMode != "now" || !cfg.createStreams {
		t.Fatalf("unexpected config %+v", cfg.relay)
	}
	if !slices.Equal(cfg.classes(), []string{"instruction", "status"}) {
		t.Fatalf("classes = %v", cfg.classes())
	}
}

func TestAsyncMaxPendingCoversBatch(t *testing.T) {
	for batch, want := range map[int]int{1: 256, 256: 256, 500: 500, 10000: 10000} {
		if got := asyncMaxPending(batch); got != want {
			t.Fatalf("asyncMaxPending(%d) = %d, want %d", batch, got, want)
		}
	}
}

func TestLogStartupSummary(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	cfg := settings{createStreams: true, replicas: 3, maxAge: 72 * time.Hour}
	cfg.relay = relay.Config{Name: "evt-relay", Site: "a", StartMode: "all", BatchSize: 500,
		Tables: tables.All()[:2], PollInterval: 2 * time.Second, StatusInterval: 30 * time.Second}
	logStartup(cfg, 2)
	var entry map[string]any
	if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
		t.Fatalf("log %q: %v", logs.String(), err)
	}
	if entry["level"] != "INFO" || entry["msg"] != "evt-relay starting" || entry["site"] != "a" ||
		entry["relay"] != "evt-relay" || entry["start_mode"] != "all" || entry["batch_size"] != float64(500) ||
		entry["async_max_pending"] != float64(500) || entry["pool_max"] != float64(2) ||
		entry["create_streams"] != true || entry["stream_replicas"] != float64(3) {
		t.Fatalf("startup log = %v", entry)
	}
}

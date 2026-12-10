package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func TestRawPolicyEnv(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "jetstream")
	t.Setenv("NATS_URL", "nats://localhost")
	t.Setenv("INGEST_STREAM", "raw-a1")

	for _, tc := range []struct {
		name, retention, discard, invalid string
		wantRetention                     jetstream.RetentionPolicy
		wantDiscard                       jetstream.DiscardPolicy
	}{
		{name: "defaults", wantRetention: jetstream.LimitsPolicy, wantDiscard: jetstream.DiscardNew},
		{name: "explicit", retention: "interest", discard: "old", wantRetention: jetstream.InterestPolicy, wantDiscard: jetstream.DiscardOld},
		{name: "invalid retention", retention: "workqueue", invalid: "JS_RETENTION"},
		{name: "invalid discard", discard: "drop", invalid: "JS_DISCARD"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.retention != "" {
				t.Setenv("JS_RETENTION", tc.retention)
			}
			if tc.discard != "" {
				t.Setenv("JS_DISCARD", tc.discard)
			}
			cfg, err := load()
			if tc.invalid != "" {
				if err == nil || !strings.Contains(err.Error(), tc.invalid) {
					t.Fatalf("load error = %v, want %s diagnostic", err, tc.invalid)
				}
				return
			}
			if err != nil || cfg.retention != tc.wantRetention || cfg.discard != tc.wantDiscard {
				t.Fatalf("load returned retention=%v discard=%v err=%v, want %v/%v", cfg.retention, cfg.discard, err, tc.wantRetention, tc.wantDiscard)
			}
		})
	}
}

func TestRejectInvalidParityEnv(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "direct-db")
	t.Setenv("DATABASE_URL", "postgresql://localhost/test")
	for name, value := range map[string]string{
		"HTTP_PORT": "0", "ADMIN_PORT": "0",
		"INGEST_MAX_BODY_BYTES": "0", "INGEST_MAX_DECOMPRESSED_BYTES": "0", "JS_MAX_BYTES": "0",
		"QUARANTINE_MAX_AGE": "0h", "QUARANTINE_MAX_BYTES": "0", "PUBLISH_RETRY_TOTAL": "0s",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, value)
			if _, err := load(); err == nil {
				t.Fatalf("accepted %s=%q", name, value)
			}
		})
	}
}

func TestQuarantineDefaults(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "direct-db")
	t.Setenv("DATABASE_URL", "postgresql://localhost/test")
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.quarantineAge != 168*time.Hour || cfg.quarantineBytes != 1<<30 {
		t.Fatalf("unexpected quarantine defaults: age=%s bytes=%d", cfg.quarantineAge, cfg.quarantineBytes)
	}
}

func TestLoadValidatesBackendEnv(t *testing.T) {
	t.Run("jetstream invalid stream name", func(t *testing.T) {
		t.Setenv("SITE_ID", "test")
		t.Setenv("PIPELINE_MODE", "jetstream")
		t.Setenv("NATS_URL", "nats://localhost")
		t.Setenv("INGEST_STREAM", "raw.*")
		if _, err := load(); err == nil || err.Error() != "invalid INGEST_STREAM" {
			t.Fatalf("got err=%v, want invalid INGEST_STREAM", err)
		}
	})

	t.Run("jetstream missing NATS_URL with only SITE_ID", func(t *testing.T) {
		t.Setenv("SITE_ID", "ci")
		for _, name := range []string{"PIPELINE_MODE", "NATS_URL", "NATS_URL_FILE", "INGEST_STREAM", "INGEST_STREAM_FILE"} {
			if prev, ok := os.LookupEnv(name); ok {
				t.Cleanup(func() { _ = os.Setenv(name, prev) })
			} else {
				t.Cleanup(func() { _ = os.Unsetenv(name) })
			}
			_ = os.Unsetenv(name)
		}
		_, err := load()
		if err == nil || err.Error() != "NATS_URL is required" {
			t.Fatalf("got err=%v, want exact %q", err, "NATS_URL is required")
		}
	})

	t.Run("jetstream missing NATS_URL", func(t *testing.T) {
		t.Setenv("SITE_ID", "test")
		t.Setenv("PIPELINE_MODE", "jetstream")
		t.Setenv("NATS_URL", "")
		t.Setenv("INGEST_STREAM", "raw")
		_, err := load()
		if err == nil || !strings.Contains(err.Error(), "NATS_URL") {
			t.Fatalf("got err=%v, want NATS_URL error", err)
		}
	})

	t.Run("jetstream NATS_URL_FILE", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "nats_url")
		if err := os.WriteFile(file, []byte("nats://localhost:4222\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SITE_ID", "test")
		t.Setenv("PIPELINE_MODE", "jetstream")
		t.Setenv("NATS_URL_FILE", file)
		t.Setenv("INGEST_STREAM", "raw")
		if _, err := load(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("direct-db missing DATABASE_URL", func(t *testing.T) {
		t.Setenv("SITE_ID", "test")
		t.Setenv("PIPELINE_MODE", "direct-db")
		t.Setenv("DATABASE_URL", "")
		_, err := load()
		if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
			t.Fatalf("got err=%v, want DATABASE_URL error", err)
		}
	})

	t.Run("direct-db invalid DATABASE_URL", func(t *testing.T) {
		t.Setenv("SITE_ID", "test")
		t.Setenv("PIPELINE_MODE", "direct-db")
		t.Setenv("DATABASE_URL", "://bad-url")
		_, err := load()
		if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
			t.Fatalf("got err=%v, want DATABASE_URL error", err)
		}
	})

	t.Run("direct-db invalid DB_POOL_MAX", func(t *testing.T) {
		t.Setenv("SITE_ID", "test")
		t.Setenv("PIPELINE_MODE", "direct-db")
		t.Setenv("DATABASE_URL", "postgresql://localhost/test")
		t.Setenv("DB_POOL_MIN", "4")
		t.Setenv("DB_POOL_MAX", "2")
		_, err := load()
		if err == nil || !strings.Contains(err.Error(), "DB_POOL_MAX") {
			t.Fatalf("got err=%v, want DB_POOL_MAX error", err)
		}
	})
}

func TestReplicaEnv(t *testing.T) {
	base := func(t *testing.T) {
		t.Setenv("SITE_ID", "test")
		t.Setenv("PIPELINE_MODE", "jetstream")
		t.Setenv("NATS_URL", "nats://localhost")
		t.Setenv("INGEST_STREAM", "raw")
	}
	for _, name := range []string{"JS_REPLICAS", "QUARANTINE_REPLICAS"} {
		for _, value := range []string{"0", "6", "abc"} {
			t.Run(name+"="+value, func(t *testing.T) {
				base(t)
				t.Setenv(name, value)
				if _, err := load(); err == nil || err.Error() != "invalid "+name {
					t.Fatalf("got err=%v, want invalid %s", err, name)
				}
			})
		}
	}
	t.Run("defaults", func(t *testing.T) {
		base(t)
		cfg, err := load()
		if err != nil || cfg.replicas != 1 || cfg.quarantineReps != 1 {
			t.Fatalf("got replicas=%d quarantine=%d err=%v, want 1 and 1", cfg.replicas, cfg.quarantineReps, err)
		}
	})
	t.Run("quarantine follows JS_REPLICAS", func(t *testing.T) {
		base(t)
		t.Setenv("JS_REPLICAS", "3")
		cfg, err := load()
		if err != nil || cfg.replicas != 3 || cfg.quarantineReps != 3 {
			t.Fatalf("got replicas=%d quarantine=%d err=%v, want 3 and 3", cfg.replicas, cfg.quarantineReps, err)
		}
		t.Setenv("QUARANTINE_REPLICAS", "1")
		cfg, err = load()
		if err != nil || cfg.replicas != 3 || cfg.quarantineReps != 1 {
			t.Fatalf("got replicas=%d quarantine=%d err=%v, want 3 and 1", cfg.replicas, cfg.quarantineReps, err)
		}
	})
}

func TestLoadInflightBudget(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "direct-db")
	t.Setenv("DATABASE_URL", "postgres://localhost/test")
	t.Setenv("INGEST_MAX_INFLIGHT", "7")
	t.Setenv("INGEST_INFLIGHT_BYTES", "768MiB")
	cfg, err := load()
	if err != nil || cfg.intake.Inflight != 7 || cfg.intake.InflightBytes != 768<<20 {
		t.Fatalf("inflight config = %+v, error = %v", cfg.intake, err)
	}
	t.Setenv("INGEST_INFLIGHT_BYTES", "1MiB")
	if _, err := load(); err == nil || !strings.Contains(err.Error(), "INGEST_INFLIGHT_BYTES") {
		t.Fatalf("expected insufficient budget error, got %v", err)
	}
}

func TestStartupSummaryHasNoSecrets(t *testing.T) {
	t.Setenv("SITE_ID", "site-a")
	t.Setenv("PIPELINE_MODE", "jetstream")
	t.Setenv("NATS_URL", "nats://user:natspass@nats:4222")
	t.Setenv("INGEST_STREAM", "raw-a1")
	t.Setenv("JS_RETENTION", "interest")
	t.Setenv("JS_DISCARD", "old")
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	attrs := cfg.summary()
	got := map[string]any{}
	for i := 0; i+1 < len(attrs); i += 2 {
		got[attrs[i].(string)] = attrs[i+1]
	}
	for key, want := range map[string]any{
		"site": "site-a", "mode": "jetstream", "stream": "raw-a1", "js_retention": "interest", "js_discard": "old",
		"max_body_bytes": int64(16 << 20), "max_inflight": 64,
	} {
		if got[key] != want {
			t.Fatalf("summary[%q] = %v, want %v (all: %v)", key, got[key], want, got)
		}
	}
	if text := fmt.Sprint(attrs...); strings.Contains(text, "natspass") || strings.Contains(text, "nats://") {
		t.Fatalf("summary leaks the NATS URL: %s", text)
	}
}

func TestReplayKeysEnv(t *testing.T) {
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "jetstream")
	t.Setenv("NATS_URL", "nats://localhost")
	t.Setenv("INGEST_STREAM", "raw-a1")
	cfg, err := load()
	if err != nil || cfg.intake.Replay != nil {
		t.Fatalf("replay enabled without INGEST_REPLAY_KEYS_FILE: %v", err)
	}
	keys := filepath.Join(t.TempDir(), "keys.json")
	if err := os.WriteFile(keys, []byte(`{"replay":"secret"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("INGEST_REPLAY_KEYS_FILE", keys)
	if cfg, err = load(); err != nil || cfg.intake.Replay == nil {
		t.Fatalf("replay not enabled: %v", err)
	}
	t.Setenv("INGEST_REPLAY_KEYS_FILE", filepath.Join(t.TempDir(), "missing.json"))
	if _, err := load(); err == nil || err.Error() != "invalid INGEST_REPLAY_KEYS_FILE" {
		t.Fatalf("missing key file: %v", err)
	}
}

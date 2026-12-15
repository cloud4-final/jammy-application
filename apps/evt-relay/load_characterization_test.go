package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var updateGolden = flag.Bool("update", false, "rewrite testdata/load_golden.txt")

const (
	goldenPath    = "testdata/load_golden.txt"
	secretDSN     = "postgres://u:DSNSECRETMARK@h/db"
	secretNATS    = "nats://u:NATSSECRETMARK@h:4222"
	secretFileDSN = "postgres://u:FILESECRETMARK@h/db"
)

type loadCase struct {
	name  string
	env   map[string]string
	files map[string]string
}

var characterizationVars = []string{
	"SITE_ID", "INSTANCE_ID", "LOG_LEVEL", "PIPELINE_MODE", "HTTP_PORT", "ADMIN_PORT", "SHUTDOWN_TIMEOUT_SECONDS",
	"DATABASE_URL", "NATS_URL",
	"EVT_SUBJECT_SITE", "EVT_RELAY_NAME", "EVT_TABLES", "EVT_POLL_INTERVAL", "EVT_STATUS_POLL_INTERVAL",
	"EVT_BATCH_SIZE", "EVT_SUMMARY_LOOKBACK", "EVT_START_MODE", "EVT_CREATE_STREAMS",
	"EVT_STREAM_REPLICAS", "EVT_STREAM_MAX_AGE",
}

func loadCases() []loadCase {
	cases := []loadCase{
		{name: "defaults"},
		{name: "all-overrides", env: map[string]string{
			"EVT_RELAY_NAME": "relay-2", "EVT_TABLES": "summary_1m,instructions", "EVT_POLL_INTERVAL": "5s",
			"EVT_STATUS_POLL_INTERVAL": "2m", "EVT_BATCH_SIZE": "10000", "EVT_SUMMARY_LOOKBACK": "24h",
			"EVT_START_MODE": "now", "EVT_CREATE_STREAMS": "true", "EVT_STREAM_REPLICAS": "5", "EVT_STREAM_MAX_AGE": "1h",
			"HTTP_PORT": "8081", "ADMIN_PORT": "9091", "LOG_LEVEL": "debug", "PIPELINE_MODE": "direct-db",
			"SHUTDOWN_TIMEOUT_SECONDS": "40",
		}},
		{name: "shutdown-timeout-floor", env: map[string]string{"SHUTDOWN_TIMEOUT_SECONDS": "1"}},
		{name: "shutdown-timeout-zero", env: map[string]string{"SHUTDOWN_TIMEOUT_SECONDS": "0"}},
		{name: "database-url-unset", env: map[string]string{"DATABASE_URL": ""}},
		{name: "nats-url-empty", env: map[string]string{"NATS_URL": ""}},
		{name: "nats-url-http", env: map[string]string{"NATS_URL": "http://localhost:4222"}},
		{name: "site-id-empty", env: map[string]string{"SITE_ID": ""}},
		{name: "pipeline-bogus", env: map[string]string{"PIPELINE_MODE": "bogus"}},
		{name: "admin-port-plus", env: map[string]string{"ADMIN_PORT": "+80"}},
		{name: "http-port-zero", env: map[string]string{"HTTP_PORT": "0"}},
		{name: "subject-site-upper", env: map[string]string{"EVT_SUBJECT_SITE": "A"}},
		{name: "subject-site-dash", env: map[string]string{"EVT_SUBJECT_SITE": "-a"}},
		{name: "subject-site-digit-dash", env: map[string]string{"EVT_SUBJECT_SITE": "1-a"}},
		{name: "subject-site-empty", env: map[string]string{"EVT_SUBJECT_SITE": ""}},
		{name: "relay-name-empty", env: map[string]string{"EVT_RELAY_NAME": ""}},
		{name: "tables-empty", env: map[string]string{"EVT_TABLES": ""}},
		{name: "tables-double-comma", env: map[string]string{"EVT_TABLES": "instructions,,commands"}},
		{name: "tables-space", env: map[string]string{"EVT_TABLES": "instructions, commands"}},
		{name: "tables-unknown", env: map[string]string{"EVT_TABLES": "raw_events"}},
		{name: "tables-duplicate", env: map[string]string{"EVT_TABLES": "commands,commands"}},
		{name: "tables-single", env: map[string]string{"EVT_TABLES": "incidents"}},
		{name: "start-mode-empty", env: map[string]string{"EVT_START_MODE": ""}},
		{name: "start-mode-latest", env: map[string]string{"EVT_START_MODE": "latest"}},
		{name: "start-mode-now", env: map[string]string{"EVT_START_MODE": "now"}},
		{name: "create-empty", env: map[string]string{"EVT_CREATE_STREAMS": ""}},
		{name: "create-yes", env: map[string]string{"EVT_CREATE_STREAMS": "yes"}},
		{name: "create-true-upper", env: map[string]string{"EVT_CREATE_STREAMS": "TRUE"}},
		{name: "create-true", env: map[string]string{"EVT_CREATE_STREAMS": "true"}},
		{name: "batch-empty", env: map[string]string{"EVT_BATCH_SIZE": ""}},
		{name: "batch-zero", env: map[string]string{"EVT_BATCH_SIZE": "0"}},
		{name: "batch-one", env: map[string]string{"EVT_BATCH_SIZE": "1"}},
		{name: "batch-max", env: map[string]string{"EVT_BATCH_SIZE": "10000"}},
		{name: "batch-over", env: map[string]string{"EVT_BATCH_SIZE": "10001"}},
		{name: "batch-negative", env: map[string]string{"EVT_BATCH_SIZE": "-1"}},
		{name: "batch-plus", env: map[string]string{"EVT_BATCH_SIZE": "+5"}},
		{name: "batch-leading-zero", env: map[string]string{"EVT_BATCH_SIZE": "007"}},
		{name: "batch-space", env: map[string]string{"EVT_BATCH_SIZE": " 5"}},
		{name: "batch-text", env: map[string]string{"EVT_BATCH_SIZE": "x"}},
		{name: "batch-huge", env: map[string]string{"EVT_BATCH_SIZE": "99999999999999999999"}},
		{name: "replicas-empty", env: map[string]string{"EVT_STREAM_REPLICAS": ""}},
		{name: "replicas-zero", env: map[string]string{"EVT_STREAM_REPLICAS": "0"}},
		{name: "replicas-one", env: map[string]string{"EVT_STREAM_REPLICAS": "1"}},
		{name: "replicas-five", env: map[string]string{"EVT_STREAM_REPLICAS": "5"}},
		{name: "replicas-six", env: map[string]string{"EVT_STREAM_REPLICAS": "6"}},
		{name: "replicas-plus", env: map[string]string{"EVT_STREAM_REPLICAS": "+2"}},
		{name: "poll-empty", env: map[string]string{"EVT_POLL_INTERVAL": ""}},
		{name: "poll-zero", env: map[string]string{"EVT_POLL_INTERVAL": "0s"}},
		{name: "poll-ms", env: map[string]string{"EVT_POLL_INTERVAL": "500ms"}},
		{name: "poll-one-second", env: map[string]string{"EVT_POLL_INTERVAL": "1s"}},
		{name: "poll-no-unit", env: map[string]string{"EVT_POLL_INTERVAL": "2"}},
		{name: "poll-hours", env: map[string]string{"EVT_POLL_INTERVAL": "1h"}},
		{name: "status-empty", env: map[string]string{"EVT_STATUS_POLL_INTERVAL": ""}},
		{name: "status-zero", env: map[string]string{"EVT_STATUS_POLL_INTERVAL": "0s"}},
		{name: "status-one-minute", env: map[string]string{"EVT_STATUS_POLL_INTERVAL": "1m"}},
		{name: "lookback-empty", env: map[string]string{"EVT_SUMMARY_LOOKBACK": ""}},
		{name: "lookback-zero", env: map[string]string{"EVT_SUMMARY_LOOKBACK": "0s"}},
		{name: "lookback-max", env: map[string]string{"EVT_SUMMARY_LOOKBACK": "24h"}},
		{name: "lookback-over", env: map[string]string{"EVT_SUMMARY_LOOKBACK": "25h"}},
		{name: "lookback-minutes-over", env: map[string]string{"EVT_SUMMARY_LOOKBACK": "1441m"}},
		{name: "lookback-no-unit", env: map[string]string{"EVT_SUMMARY_LOOKBACK": "2"}},
		{name: "max-age-empty", env: map[string]string{"EVT_STREAM_MAX_AGE": ""}},
		{name: "max-age-zero", env: map[string]string{"EVT_STREAM_MAX_AGE": "0s"}},
		{name: "max-age-days", env: map[string]string{"EVT_STREAM_MAX_AGE": "3d"}},
		{name: "max-age-large", env: map[string]string{"EVT_STREAM_MAX_AGE": "9999h"}},
		{name: "max-age-overflow", env: map[string]string{"EVT_STREAM_MAX_AGE": "99999999999999h"}},
		{name: "file-batch", files: map[string]string{"EVT_BATCH_SIZE": "42\n"}},
		{name: "file-batch-overrides-env", env: map[string]string{"EVT_BATCH_SIZE": "7"}, files: map[string]string{"EVT_BATCH_SIZE": "42"}},
		{name: "file-batch-invalid", env: map[string]string{"EVT_BATCH_SIZE": "7"}, files: map[string]string{"EVT_BATCH_SIZE": "0"}},
		{name: "file-batch-empty-content", files: map[string]string{"EVT_BATCH_SIZE": ""}},
		{name: "file-replicas", files: map[string]string{"EVT_STREAM_REPLICAS": "2"}},
		{name: "file-poll", files: map[string]string{"EVT_POLL_INTERVAL": "4s"}},
		{name: "file-lookback-over", files: map[string]string{"EVT_SUMMARY_LOOKBACK": "48h"}},
		{name: "file-max-age", files: map[string]string{"EVT_STREAM_MAX_AGE": "10h\r\n"}},
		{name: "file-tables", files: map[string]string{"EVT_TABLES": "commands,incidents"}},
		{name: "file-subject-site", env: map[string]string{"EVT_SUBJECT_SITE": ""}, files: map[string]string{"EVT_SUBJECT_SITE": "site-9"}},
		{name: "file-relay-name", files: map[string]string{"EVT_RELAY_NAME": "from-file"}},
		{name: "file-start-mode", files: map[string]string{"EVT_START_MODE": "now"}},
		{name: "file-create-streams", files: map[string]string{"EVT_CREATE_STREAMS": "true"}},
		{name: "file-database-url", env: map[string]string{"DATABASE_URL": ""}, files: map[string]string{"DATABASE_URL": secretFileDSN}},
		{name: "file-database-url-empty", files: map[string]string{"DATABASE_URL": ""}},
		{name: "file-nats-url-invalid", files: map[string]string{"NATS_URL": "http://h:4222"}},
		{name: "file-site-id", env: map[string]string{"SITE_ID": ""}, files: map[string]string{"SITE_ID": "site-from-file"}},
		{name: "file-shutdown-timeout", files: map[string]string{"SHUTDOWN_TIMEOUT_SECONDS": "60"}},
		{name: "file-unreadable-batch", env: map[string]string{"EVT_BATCH_SIZE": "7", "EVT_BATCH_SIZE_FILE": "/nonexistent/jammy-char/batch"}},
		{name: "file-unreadable-replicas", env: map[string]string{"EVT_STREAM_REPLICAS_FILE": "/nonexistent/jammy-char/replicas"}},
		{name: "file-unreadable-poll", env: map[string]string{"EVT_POLL_INTERVAL_FILE": "/nonexistent/jammy-char/poll"}},
		{name: "file-unreadable-subject-site", env: map[string]string{"EVT_SUBJECT_SITE_FILE": "/nonexistent/jammy-char/site"}},
		{name: "file-unreadable-database-url", env: map[string]string{"DATABASE_URL_FILE": "/nonexistent/jammy-char/dsn"}},
		{name: "file-unreadable-max-age", env: map[string]string{"EVT_STREAM_MAX_AGE_FILE": "/nonexistent/jammy-char/age"}},
	}
	return cases
}

func prepareCase(t *testing.T, tc loadCase) {
	t.Helper()
	for _, name := range characterizationVars {
		for _, key := range []string{name, name + "_FILE"} {
			t.Setenv(key, "")
			_ = os.Unsetenv(key)
		}
	}
	t.Setenv("SITE_ID", "site-a")
	t.Setenv("INSTANCE_ID", "inst-1")
	t.Setenv("DATABASE_URL", secretDSN)
	t.Setenv("NATS_URL", secretNATS)
	t.Setenv("EVT_SUBJECT_SITE", "b")
	for key, value := range tc.env {
		t.Setenv(key, value)
	}
	dir := t.TempDir()
	for name, content := range tc.files {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(name+"_FILE", path)
	}
}

func presence(name string) string {
	if value, ok := os.LookupEnv(name); ok && value != "" {
		return "set"
	}
	if os.Getenv(name+"_FILE") != "" {
		return "set"
	}
	return "unset"
}

func renderLoad(tc loadCase, t *testing.T) string {
	prepareCase(t, tc)
	var b strings.Builder
	fmt.Fprintf(&b, "case %s\n", tc.name)
	cfg, err := load()
	if err != nil {
		fmt.Fprintf(&b, "  error=%s\n", err.Error())
		return b.String()
	}
	var names []string
	for _, spec := range cfg.relay.Tables {
		names = append(names, spec.Name)
	}
	r := cfg.relay
	fmt.Fprintf(&b, "  site_id=%s instance_id=%s log_level=%s pipeline_mode=%s\n", cfg.SiteID, cfg.InstanceID, cfg.LogLevel, cfg.PipelineMode)
	fmt.Fprintf(&b, "  http_port=%d admin_port=%d shutdown_timeout=%s\n", cfg.HTTPPort, cfg.AdminPort, cfg.ShutdownTimeout)
	fmt.Fprintf(&b, "  database_url=%s nats_url=%s\n", presence("DATABASE_URL"), presence("NATS_URL"))
	fmt.Fprintf(&b, "  name=%s subject_site=%s start_mode=%s tables=%s\n", r.Name, r.Site, r.StartMode, strings.Join(names, ","))
	fmt.Fprintf(&b, "  batch_size=%d lookback=%s poll_interval=%s status_interval=%s\n", r.BatchSize, r.Lookback, r.PollInterval, r.StatusInterval)
	fmt.Fprintf(&b, "  prepare_retry=%s batch_timeout=%s\n", r.PrepareRetry, r.BatchTimeout)
	fmt.Fprintf(&b, "  create_streams=%t replicas=%d max_age=%s classes=%s\n", cfg.createStreams, cfg.replicas, cfg.maxAge, strings.Join(cfg.classes(), ","))
	return b.String()
}

func renderAll(t *testing.T) string {
	var b strings.Builder
	for _, tc := range loadCases() {
		b.WriteString(renderLoad(tc, t))
	}
	return b.String()
}

func TestLoadCharacterization(t *testing.T) {
	got := renderAll(t)
	if *updateGolden {
		if err := os.WriteFile(goldenPath, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		gotLines, wantLines := strings.Split(got, "\n"), strings.Split(string(want), "\n")
		for i := 0; i < len(gotLines) && i < len(wantLines); i++ {
			if gotLines[i] != wantLines[i] {
				t.Fatalf("golden mismatch at line %d:\n got: %s\nwant: %s", i+1, gotLines[i], wantLines[i])
			}
		}
		t.Fatalf("golden length mismatch: got %d lines, want %d", len(gotLines), len(wantLines))
	}
}

func TestGoldenHasNoSecrets(t *testing.T) {
	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{"SECRETMARK", "postgres://", "nats://", secretDSN, secretNATS, secretFileDSN} {
		if strings.Contains(string(want), marker) {
			t.Fatalf("golden contains %q", marker)
		}
	}
	if !strings.Contains(string(want), "database_url=set nats_url=set") {
		t.Fatal("golden lacks set markers")
	}
}

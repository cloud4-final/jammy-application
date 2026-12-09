package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/instruction-api/internal/api"
	"github.com/cloud4-final/jammy-application/apps/instruction-api/internal/repo"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/cloud4-final/jammy-application/libs/go/instruction"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	"go.opentelemetry.io/otel/metric/noop"
)

// smokePattern is the CI smoke regular expression for one-line configuration errors.
var smokePattern = regexp.MustCompile(`^([A-Z0-9_]+\ is\ required|invalid\ [A-Z0-9_]+(:.*)?)$`)

var serviceVariables = []string{
	"PIPELINE_MODE", "INSTANCE_ID", "HTTP_PORT", "ADMIN_PORT", "LOG_LEVEL", "SHUTDOWN_TIMEOUT_SECONDS",
	"HMAC_KEYS_FILE", "HMAC_MAX_SKEW_SECONDS", "INSTRUCTION_MAX_BODY_BYTES",
	"HMAC_KEY_ID_HEADER", "HMAC_TIMESTAMP_HEADER", "HMAC_SIGNATURE_HEADER", "LEASE_EPOCH_HEADER",
	"INSTRUCTION_ID_FIELD", "INSTRUCTION_POST_PATHS", "CONTROL_EVENTS_ENABLED", "WRITE_FENCE",
	"LEASE_FENCE_SECONDS", "LEASE_TTL_SECONDS",
}

func clearEnv(t *testing.T) {
	t.Helper()
	for _, name := range serviceVariables {
		for _, variable := range []string{name, name + "_FILE"} {
			if previous, ok := os.LookupEnv(variable); ok {
				t.Cleanup(func() { _ = os.Setenv(variable, previous) })
				_ = os.Unsetenv(variable)
			}
		}
	}
}

func keysFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "keys.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadSmokeMessage(t *testing.T) {
	clearEnv(t)
	t.Setenv("SITE_ID", "ci")
	_, err := load()
	if err == nil || err.Error() != "HMAC_KEYS_FILE is required" || !smokePattern.MatchString(err.Error()) {
		t.Fatalf("err = %v", err)
	}
}

func TestLoadRejectsZeroSkew(t *testing.T) {
	clearEnv(t)
	t.Setenv("SITE_ID", "a")
	t.Setenv("HMAC_KEYS_FILE", keysFile(t, `{"key":"test"}`))
	t.Setenv("HMAC_MAX_SKEW_SECONDS", "0")
	if _, err := load(); err == nil || err.Error() != "invalid HMAC_MAX_SKEW_SECONDS" {
		t.Fatalf("err = %v", err)
	}
}

func TestLoadErrors(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"missing site", map[string]string{"SITE_ID": ""}, "SITE_ID is required"},
		{"empty instance", map[string]string{"INSTANCE_ID": ""}, "INSTANCE_ID is empty and no hostname is available"},
		{"bad keys json", map[string]string{"HMAC_KEYS_FILE": "bad"}, "invalid HMAC_KEYS_FILE"},
		{"empty keys", map[string]string{"HMAC_KEYS_FILE": "{}"}, "invalid HMAC_KEYS_FILE"},
		{"empty secret", map[string]string{"HMAC_KEYS_FILE": `{"k":""}`}, "invalid HMAC_KEYS_FILE"},
		{"negative skew", map[string]string{"HMAC_MAX_SKEW_SECONDS": "-1"}, "invalid HMAC_MAX_SKEW_SECONDS"},
		{"text skew", map[string]string{"HMAC_MAX_SKEW_SECONDS": "5m"}, "invalid HMAC_MAX_SKEW_SECONDS"},
		{"zero body", map[string]string{"INSTRUCTION_MAX_BODY_BYTES": "0"}, "invalid INSTRUCTION_MAX_BODY_BYTES"},
		{"bad body", map[string]string{"INSTRUCTION_MAX_BODY_BYTES": "1MB"}, "invalid INSTRUCTION_MAX_BODY_BYTES"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			t.Setenv("SITE_ID", "a")
			t.Setenv("HMAC_KEYS_FILE", keysFile(t, `{"k":"secret"}`))
			for name, value := range c.env {
				if name == "HMAC_KEYS_FILE" {
					value = keysFile(t, value)
				}
				t.Setenv(name, value)
			}
			_, err := load()
			if err == nil || err.Error() != c.want {
				t.Fatalf("err = %v, want %q", err, c.want)
			}
		})
	}
	t.Run("missing keys file", func(t *testing.T) {
		clearEnv(t)
		t.Setenv("SITE_ID", "a")
		t.Setenv("HMAC_KEYS_FILE", filepath.Join(t.TempDir(), "missing.json"))
		if _, err := load(); err == nil || !smokePattern.MatchString(err.Error()) {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestLoadDefaultsAndOverrides(t *testing.T) {
	clearEnv(t)
	t.Setenv("SITE_ID", "a")
	t.Setenv("HMAC_KEYS_FILE", keysFile(t, `{"k":"secret"}`))
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.options.MaxBody != 65536 || cfg.HTTPPort != 8080 || cfg.AdminPort != 9090 {
		t.Fatalf("unexpected defaults %+v", cfg)
	}
	setting := filepath.Join(t.TempDir(), "body")
	if err := os.WriteFile(setting, []byte("1KiB\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("INSTRUCTION_MAX_BODY_BYTES_FILE", setting)
	if cfg, err = load(); err != nil || cfg.options.MaxBody != 1024 {
		t.Fatalf("maxBody = %d, err = %v", cfg.options.MaxBody, err)
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return listener
}

// TestHeaderTimeout covers the five-second header deadline of the public server.
func TestHeaderTimeout(t *testing.T) {
	listener := listen(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, listener, http.NotFoundHandler(), admin.New(0, nil), time.Second)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	started := time.Now()
	if _, err := conn.Write([]byte("POST /v1/instructions HTTP/1.1\r\nHost: localhost\r\n")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(7 * time.Second))
	data, _ := io.ReadAll(conn)
	elapsed := time.Since(started)
	if elapsed < 4500*time.Millisecond || elapsed >= 6500*time.Millisecond {
		t.Fatalf("connection closed after %s with %q", elapsed, data)
	}
}

// TestReadTimeout covers a client that sends headers but never sends the declared body.
func TestReadTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the ten-second read timeout")
	}
	listener := listen(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	readBody := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.ReadAll(r.Body) })
	go func() {
		done <- serve(ctx, listener, readBody, admin.New(0, nil), time.Second)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	started := time.Now()
	if _, err := conn.Write([]byte("POST /v1/instructions HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(readTimeout + 3*time.Second))
	data, _ := io.ReadAll(conn)
	elapsed := time.Since(started)
	if elapsed < readTimeout-500*time.Millisecond || elapsed >= readTimeout+2*time.Second {
		t.Fatalf("connection closed after %s with %q", elapsed, data)
	}
}

type blockingStore struct {
	entered, release chan struct{}
}

func (s blockingStore) Submit(context.Context, instruction.Instruction, []byte, *int64, string, string) (repo.Receipt, bool, error) {
	close(s.entered)
	<-s.release
	return repo.Receipt{InstructionID: "drain", Status: "accepted", ReceivedAt: "2026-11-23T01:00:00+00:00"}, true, nil
}

func (blockingStore) Detail(context.Context, string) (*repo.Detail, error) { return nil, nil }

// TestDrainingReadyz503 cancels the run context while a request is in flight:
// readiness turns 503 at once, and the request still finishes before serve returns.
func TestDrainingReadyz503(t *testing.T) {
	key := []byte("secret")
	store := blockingStore{entered: make(chan struct{}), release: make(chan struct{})}
	handler, err := api.New(hmacauth.New(map[string][]byte{"k": key}, 300), store, api.Options{MaxBody: 65536}, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	probe := admin.New(0, map[string]func(context.Context) bool{"postgres": func(context.Context) bool { return true }})
	readyz := func() int {
		w := httptest.NewRecorder()
		probe.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		return w.Code
	}
	if code := readyz(); code != 200 {
		t.Fatalf("readyz before drain = %d", code)
	}
	listener := listen(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- serve(ctx, listener, handler, probe, 5*time.Second) }()

	data := []byte(`{"instruction_id":"drain","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`)
	ts := time.Now().Unix()
	request, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://%s/v1/instructions", listener.Addr()), bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Jammy-Key-Id", "k")
	request.Header.Set("X-Jammy-Timestamp", strconv.FormatInt(ts, 10))
	request.Header.Set("X-Jammy-Signature", hmacauth.Sign(key, ts, http.MethodPost, "/v1/instructions", data))
	type result struct {
		status int
		body   map[string]any
		err    error
	}
	responses := make(chan result, 1)
	go func() {
		resp, err := http.DefaultClient.Do(request)
		if err != nil {
			responses <- result{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		responses <- result{status: resp.StatusCode, body: body}
	}()

	select {
	case <-store.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("request never reached the store")
	}
	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for readyz() != http.StatusServiceUnavailable {
		if time.Now().After(deadline) {
			t.Fatal("readyz did not turn 503 while draining")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case err := <-served:
		t.Fatalf("serve returned before the in-flight request finished: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if _, err := net.DialTimeout("tcp", listener.Addr().String(), 200*time.Millisecond); err == nil {
		t.Fatal("listener still accepts new connections while draining")
	}
	close(store.release)
	got := <-responses
	if got.err != nil || got.status != http.StatusAccepted || got.body["instruction_id"] != "drain" {
		t.Fatalf("in-flight response = %+v", got)
	}
	select {
	case err := <-served:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Fatalf("serve = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return after draining")
	}
}

func TestDrainTimeoutEndsBeforeLifecycleDeadline(t *testing.T) {
	for shutdown, want := range map[time.Duration]time.Duration{25 * time.Second: 24 * time.Second, 2 * time.Second: time.Second, 0: 0} {
		if got := drainTimeout(shutdown); got != want {
			t.Errorf("drainTimeout(%s) = %s, want %s", shutdown, got, want)
		}
	}
}

func loadWith(t *testing.T, env map[string]string) (settings, error) {
	t.Helper()
	clearEnv(t)
	t.Setenv("SITE_ID", "a")
	t.Setenv("HMAC_KEYS_FILE", keysFile(t, `{"k":"secret"}`))
	for name, value := range env {
		t.Setenv(name, value)
	}
	return load()
}

func TestPostPathsValidation(t *testing.T) {
	for _, value := range []string{"commands", "/v1/instructions,commands", " , ", ""} {
		_, err := loadWith(t, map[string]string{"INSTRUCTION_POST_PATHS": value})
		if err == nil || !strings.HasPrefix(err.Error(), "invalid INSTRUCTION_POST_PATHS") || !smokePattern.MatchString(err.Error()) {
			t.Fatalf("%q: err = %v", value, err)
		}
	}
	cfg, err := loadWith(t, map[string]string{"INSTRUCTION_POST_PATHS": " /ingest/cmd , /commands,/ingest/cmd,"})
	if err != nil || !slices.Equal(cfg.options.PostPaths, []string{"/ingest/cmd", "/commands"}) {
		t.Fatalf("paths = %v, err = %v", cfg.options.PostPaths, err)
	}
}

func TestLoadRequestShapeSettings(t *testing.T) {
	cfg, err := loadWith(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(cfg.options.EpochHeaders, []string{"X-Jammy-Lease-Epoch", "X-Lease-Epoch"}) ||
		!slices.Equal(cfg.options.IDFields, []string{"instruction_id", "command_id"}) ||
		!slices.Equal(cfg.options.PostPaths, []string{"/v1/instructions", "/commands"}) ||
		cfg.controlEvents || cfg.fence != nil {
		t.Fatalf("unexpected defaults %+v", cfg)
	}
	for _, name := range []string{"HMAC_KEY_ID_HEADER", "HMAC_TIMESTAMP_HEADER", "HMAC_SIGNATURE_HEADER", "LEASE_EPOCH_HEADER", "INSTRUCTION_ID_FIELD"} {
		if _, err := loadWith(t, map[string]string{name: "   "}); err == nil ||
			err.Error() != "invalid "+name+": must not be empty" {
			t.Fatalf("%s: err = %v", name, err)
		}
	}
	for name, value := range map[string]string{"CONTROL_EVENTS_ENABLED": "yes", "WRITE_FENCE": "1"} {
		if _, err := loadWith(t, map[string]string{name: value}); err == nil || !strings.HasPrefix(err.Error(), "invalid "+name) {
			t.Fatalf("%s: err = %v", name, err)
		}
	}
	cfg, err = loadWith(t, map[string]string{
		"CONTROL_EVENTS_ENABLED": "true", "WRITE_FENCE": "true",
		"LEASE_EPOCH_HEADER": "X-Custom-Epoch", "INSTRUCTION_ID_FIELD": "command_id,instruction_id",
	})
	if err != nil || !cfg.controlEvents || cfg.fence == nil ||
		!slices.Equal(cfg.options.EpochHeaders, []string{"X-Custom-Epoch"}) ||
		!slices.Equal(cfg.options.IDFields, []string{"command_id", "instruction_id"}) {
		t.Fatalf("cfg = %+v, err = %v", cfg, err)
	}
}

// TestLoadCustomHMACHeaders signs with the configured header names.
func TestLoadCustomHMACHeaders(t *testing.T) {
	cfg, err := loadWith(t, map[string]string{
		"HMAC_KEY_ID_HEADER": " X-Custom-Key ", "HMAC_TIMESTAMP_HEADER": "X-Custom-Ts", "HMAC_SIGNATURE_HEADER": "X-Custom-Sig",
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Now().Unix()
	header := http.Header{}
	header.Set("X-Custom-Key", "k")
	header.Set("X-Custom-Ts", strconv.FormatInt(ts, 10))
	header.Set("X-Custom-Sig", hmacauth.Sign([]byte("secret"), ts, http.MethodPost, "/v1/instructions", nil))
	signed, code := cfg.auth.ValidateHeaders(header)
	if code != "" || !signed.Verify(http.MethodPost, "/v1/instructions", nil) {
		t.Fatalf("custom headers rejected: %q", code)
	}
}

func TestLogStartupSummary(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	cfg := settings{
		Common:        config.Common{SiteID: "a", HTTPPort: 8080, AdminPort: 9090},
		auth:          hmacauth.New(map[string][]byte{"k1": []byte("super-secret-value")}, 300),
		options:       api.Options{MaxBody: 65536, PostPaths: []string{"/v1/instructions"}},
		controlEvents: true,
		fence:         leasefence.New("a", 10*time.Second),
	}
	logStartup(cfg, 4)
	var entry map[string]any
	if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
		t.Fatalf("log %q: %v", logs.String(), err)
	}
	if entry["level"] != "INFO" || entry["msg"] != "instruction-api starting" || entry["site"] != "a" ||
		entry["http_port"] != float64(8080) || entry["admin_port"] != float64(9090) ||
		entry["pool_max"] != float64(4) || entry["write_fence"] != true ||
		entry["control_events"] != true || entry["max_body_bytes"] != float64(65536) {
		t.Fatalf("startup log = %v", entry)
	}
	if strings.Contains(logs.String(), "super-secret-value") {
		t.Fatal("startup log leaks a key")
	}
}

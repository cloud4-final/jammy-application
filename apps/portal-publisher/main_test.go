package main

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/cloud4-final/jammy-application/apps/portal-publisher/internal/publish"
	"github.com/cloud4-final/jammy-application/libs/go/k8slease"
	"github.com/cloud4-final/jammy-application/libs/go/s3x"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/metric/noop"
	"k8s.io/client-go/kubernetes/fake"
)

var smokeError = regexp.MustCompile(`^([A-Z0-9_]+\ is\ required|invalid\ [A-Z0-9_]+(:.*)?)$`)

// isolate unsets settings so only the values a test sets apply.
func isolate(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"SITE_ID", "INSTANCE_ID", "S3_BUCKET", "S3_PREFIX", "PORTAL_PREFIX", "PORTAL_INTERVAL_SECONDS",
		"LEADER_ELECTION", "LEADER_ELECTION_LEASE", "POD_NAMESPACE", "PORTAL_LIVE_INTERVAL_SECONDS",
	} {
		for _, key := range []string{name, name + "_FILE"} {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestRejectsInvalidEnv(t *testing.T) {
	t.Run("smoke", func(t *testing.T) {
		isolate(t)
		t.Setenv("SITE_ID", "ci")
		_, err := load()
		if err == nil || err.Error() != "S3_BUCKET is required" || !smokeError.MatchString(err.Error()) {
			t.Fatalf("err=%v", err)
		}
	})
	for _, tc := range []struct{ name, value, want string }{
		{"INSTANCE_ID", "", "INSTANCE_ID is empty and no hostname is available"},
		{"PORTAL_INTERVAL_SECONDS", "0", "PORTAL_INTERVAL_SECONDS must be positive"},
		{"PORTAL_INTERVAL_SECONDS", "-1", "invalid PORTAL_INTERVAL_SECONDS"},
		{"PORTAL_INTERVAL_SECONDS", "1.5", "invalid PORTAL_INTERVAL_SECONDS"},
		{"PORTAL_INTERVAL_SECONDS", "19", "PORTAL_INTERVAL_SECONDS must be at least 20"},
	} {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			isolate(t)
			t.Setenv("SITE_ID", "site-a")
			t.Setenv("S3_BUCKET", "test-bucket")
			t.Setenv(tc.name, tc.value)
			if _, err := load(); err == nil || err.Error() != tc.want {
				t.Fatalf("err=%v want %q", err, tc.want)
			}
		})
	}
}

func TestLoadDefaultsAndPrefix(t *testing.T) {
	isolate(t)
	t.Setenv("SITE_ID", "site-a")
	t.Setenv("S3_BUCKET", "test-bucket")
	t.Setenv("S3_PREFIX", "/site-b/")
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.interval != 60 || cfg.portalPrefix != "portal" || cfg.bucket != "test-bucket" {
		t.Fatalf("cfg=%+v", cfg)
	}
	if prefix := publish.New(nil, nil, cfg.bucket, cfg.s3Prefix, cfg.portalPrefix, nil).Prefix(); prefix != "site-b/portal" {
		t.Fatalf("prefix=%q", prefix)
	}
}

func TestStartupSummaryLog(t *testing.T) {
	isolate(t)
	t.Setenv("SITE_ID", "site-a")
	t.Setenv("S3_BUCKET", "test-bucket")
	t.Setenv("S3_PREFIX", "site-a")
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	cfg.logStartup()
	line := logs.String()
	for _, want := range []string{"level=INFO", `msg="portal-publisher started"`, "interval_s=60", "bucket=test-bucket",
		"prefix=site-a/portal", "leader_election=disabled"} {
		if !strings.Contains(line, want) {
			t.Fatalf("log %q lacks %q", line, want)
		}
	}
}

// TestS3ClientUsesAWSCABundle checks that the S3 client run() builds through
// s3x.New reads AWS_CA_BUNDLE (PR #33 mounts the bundle and sets this env).
func TestS3ClientUsesAWSCABundle(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing-ca.pem")
	t.Setenv("AWS_CA_BUNDLE", missing)
	if _, err := s3x.New(context.Background()); err == nil || !strings.Contains(err.Error(), missing) {
		t.Fatalf("err=%v, want an error naming %s", err, missing)
	}
}

// oneRow returns one tenant summary row for every query.
type oneRow struct{}

func (oneRow) Query(context.Context, string, ...any) (pgx.Rows, error) { return &fakeRows{}, nil }

type fakeRows struct{ done bool }

func (*fakeRows) Close()                                       {}
func (*fakeRows) Err() error                                   { return nil }
func (*fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (*fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (*fakeRows) Values() ([]any, error)                       { return nil, nil }
func (*fakeRows) RawValues() [][]byte                          { return nil }
func (*fakeRows) Conn() *pgx.Conn                              { return nil }
func (r *fakeRows) Next() bool {
	if r.done {
		return false
	}
	r.done = true
	return true
}
func (*fakeRows) Scan(dest ...any) error {
	*dest[0].(*string) = "tenant-1"
	*dest[1].(*string) = "asset-1"
	*dest[2].(*int64) = 1
	*dest[3].(*float64) = 1
	*dest[4].(*float64) = 1
	*dest[5].(*float64) = 1
	return nil
}

// latestWrites counts latest.json writes per replica.
type latestWrites struct {
	mu sync.Mutex
	by map[string]int
}

func (w *latestWrites) count(id string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.by[id]
}

type recordingStore struct {
	writes *latestWrites
	id     string
}

func (s recordingStore) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	if strings.HasSuffix(aws.ToString(in.Key), "/latest.json") {
		s.writes.mu.Lock()
		s.writes.by[s.id]++
		s.writes.mu.Unlock()
	}
	return &s3.PutObjectOutput{}, nil
}

func (recordingStore) HeadBucket(context.Context, *s3.HeadBucketInput, ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	return &s3.HeadBucketOutput{}, nil
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestOnlyLeaderPublishes(t *testing.T) {
	client := fake.NewClientset()
	timing := k8slease.Timing{LeaseDuration: time.Second, RenewDeadline: 500 * time.Millisecond, RetryPeriod: 100 * time.Millisecond}
	counter, err := noop.NewMeterProvider().Meter("test").Int64Counter("jammy_portal_publish")
	if err != nil {
		t.Fatal(err)
	}
	writes := &latestWrites{by: map[string]int{}}
	start := func(ctx context.Context, id string) *k8slease.Elector {
		election := k8slease.Config{Mode: k8slease.ModeKubernetes, Namespace: "jammy",
			LeaseName: "jammy-platform-portal-publisher", Identity: id}
		publisher := publish.New(oneRow{}, recordingStore{writes: writes, id: id}, "bucket", "", "portal", counter)
		elector, err := newElector(client, election, timing, publisher, 60, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { elector.Run(ctx); close(done) }()
		t.Cleanup(func() { <-done })
		return elector
	}

	ctx1, stop1 := context.WithCancel(context.Background())
	defer stop1()
	first := start(ctx1, "portal-publisher-1")
	waitUntil(t, "the first replica to publish latest.json", func() bool { return writes.count("portal-publisher-1") > 0 })
	ctx2, stop2 := context.WithCancel(context.Background())
	defer stop2()
	second := start(ctx2, "portal-publisher-2")
	time.Sleep(2 * time.Second) // two lease durations
	if second.IsLeader() || writes.count("portal-publisher-2") != 0 {
		t.Fatalf("follower leads=%v and wrote latest.json %d times", second.IsLeader(), writes.count("portal-publisher-2"))
	}

	stop1()
	waitUntil(t, "the second replica to publish after the leader stopped",
		func() bool { return writes.count("portal-publisher-2") > 0 })
	if first.IsLeader() {
		t.Fatal("stopped replica still leads")
	}
}

func TestAWSOnlyConfigBuildsAWSReadinessClient(t *testing.T) {
	isolate(t)
	t.Setenv("SITE_ID", "site-b")
	t.Setenv("S3_BUCKET", "")
	t.Setenv("S3_ENDPOINT", "not-an-endpoint")
	t.Setenv("AWS_ACCESS_KEY_ID", "garage-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "garage-secret")
	t.Setenv("AWS_CA_BUNDLE", "")
	t.Setenv("PORTAL_AWS_BUCKET", "portal-bucket")
	t.Setenv("PORTAL_AWS_REGION", "ap-northeast-2")
	t.Setenv("PORTAL_AWS_PROFILE", "portal-test")
	t.Setenv("PORTAL_AWS_LEASE_HOLDER", "B")
	profile := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(profile, []byte("[profile portal-test]\naws_access_key_id = portal-key\naws_secret_access_key = portal-secret\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", profile)
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.bucket != "" || cfg.aws.bucket != "portal-bucket" {
		t.Fatalf("unexpected bucket selection %q / %q", cfg.bucket, cfg.aws.bucket)
	}
	client, _, err := cfg.aws.clients(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	opts := client.Options()
	opts.HTTPClient = readinessHTTPFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodHead || r.URL.Host != "portal-bucket.s3.ap-northeast-2.amazonaws.com" ||
			!strings.Contains(r.Header.Get("Authorization"), "Credential=portal-key/") {
			t.Errorf("unexpected AWS readiness request %s %s", r.Method, r.URL)
		}
		return &http.Response{StatusCode: 200, Body: http.NoBody, Header: make(http.Header)}, nil
	})
	if !publish.S3Ready(s3.New(opts), cfg.aws.bucket)(t.Context()) {
		t.Fatal("AWS bucket readiness failed")
	}
}

type readinessHTTPFunc func(*http.Request) (*http.Response, error)

func (f readinessHTTPFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestInvalidAWSProfileDoesNotRejectGarageConfiguration(t *testing.T) {
	isolate(t)
	t.Setenv("SITE_ID", "site-a")
	t.Setenv("S3_BUCKET", "garage")
	t.Setenv("PORTAL_AWS_BUCKET", "aws")
	t.Setenv("PORTAL_AWS_PROFILE", "")
	cfg, err := load()
	if err != nil || cfg.bucket != "garage" || cfg.aws.bucket != "aws" {
		t.Fatalf("Garage configuration blocked by AWS setup: %v", err)
	}
	if _, _, err := cfg.aws.clients(t.Context()); err == nil {
		t.Fatal("invalid AWS configuration was accepted by the AWS client")
	}
}

func TestLiveIntervalIsOffByDefaultAndNeedsAWS(t *testing.T) {
	for _, tc := range []struct {
		name, value, bucket string
		want                time.Duration
		err                 string
	}{
		{"default", "", "", 0, ""},
		{"on", "5", "aws", 5 * time.Second, ""},
		{"without AWS", "5", "", 0, "PORTAL_LIVE_INTERVAL_SECONDS requires PORTAL_AWS_BUCKET"},
		{"invalid", "-1", "aws", 0, "invalid PORTAL_LIVE_INTERVAL_SECONDS"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			t.Setenv("SITE_ID", "site-a")
			t.Setenv("S3_BUCKET", "garage")
			t.Setenv("PORTAL_AWS_BUCKET", tc.bucket)
			t.Setenv("PORTAL_LIVE_INTERVAL_SECONDS", tc.value)
			if tc.value == "" {
				if err := os.Unsetenv("PORTAL_LIVE_INTERVAL_SECONDS"); err != nil {
					t.Fatal(err)
				}
			}
			cfg, err := load()
			if (err == nil) != (tc.err == "") || (err != nil && err.Error() != tc.err) {
				t.Fatalf("err=%v want %q", err, tc.err)
			}
			if err == nil && cfg.liveInterval != tc.want {
				t.Fatalf("interval=%s", cfg.liveInterval)
			}
		})
	}
}

func TestLiveLoopRunsOnlyWhileLeading(t *testing.T) {
	client := fake.NewClientset()
	timing := k8slease.Timing{LeaseDuration: time.Second, RenewDeadline: 500 * time.Millisecond, RetryPeriod: 100 * time.Millisecond}
	counter, err := noop.NewMeterProvider().Meter("test").Int64Counter("jammy_portal_publish")
	if err != nil {
		t.Fatal(err)
	}
	publisher := publish.New(oneRow{}, recordingStore{writes: &latestWrites{by: map[string]int{}}}, "bucket", "", "portal", counter)
	started, stopped := make(chan struct{}), make(chan struct{})
	elector, err := newElector(client, k8slease.Config{Mode: k8slease.ModeKubernetes, Namespace: "jammy",
		LeaseName: "jammy-platform-portal-publisher", Identity: "one"}, timing, publisher, 60, 0,
		func(ctx context.Context) {
			close(started)
			<-ctx.Done()
			close(stopped)
		})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { elector.Run(ctx); close(done) }()
	<-started
	cancel()
	<-done
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("live loop outlived leadership")
	}
}

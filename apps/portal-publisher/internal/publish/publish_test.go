package publish

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const bucket = "test-bucket"

var testMinute = time.Date(2026, 11, 23, 1, 0, 0, 0, time.UTC)

// fakeRows serves fixed rows through the pgx.Rows interface.
type fakeRows struct {
	rows [][]any
	next int
}

func (r *fakeRows) Close()                                       {}
func (r *fakeRows) Err() error                                   { return nil }
func (r *fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeRows) Values() ([]any, error)                       { return r.rows[r.next-1], nil }
func (r *fakeRows) RawValues() [][]byte                          { return nil }
func (r *fakeRows) Conn() *pgx.Conn                              { return nil }
func (r *fakeRows) Next() bool {
	r.next++
	return r.next <= len(r.rows)
}

func (r *fakeRows) Scan(dest ...any) error {
	for i, value := range r.rows[r.next-1] {
		switch target := dest[i].(type) {
		case *string:
			*target = value.(string)
		case *int64:
			*target = int64(value.(int))
		case *float64:
			*target = float64(value.(int))
		default:
			return errors.New("unexpected scan target")
		}
	}
	return nil
}

type fakeDB struct {
	rows    [][]any
	err     error
	minutes []time.Time
}

func (db *fakeDB) Query(_ context.Context, _ string, args ...any) (pgx.Rows, error) {
	db.minutes = append(db.minutes, args[0].(time.Time))
	if db.err != nil {
		return nil, db.err
	}
	return &fakeRows{rows: db.rows}, nil
}

// memStore records objects. A put blocks while stall is set until its
// context ends or release closes.
type memStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	puts    []string
	fail    func(key string) error
	stall   bool
	release chan struct{}
}

func newStore() *memStore {
	return &memStore{objects: map[string][]byte{}, release: make(chan struct{})}
}

func (s *memStore) PutObject(ctx context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	if *in.Bucket != bucket || *in.ContentType != "application/json" {
		return nil, errors.New("unexpected bucket or content type")
	}
	s.mu.Lock()
	s.puts = append(s.puts, *in.Key)
	stall, fail := s.stall, s.fail
	s.mu.Unlock()
	if stall {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.release:
		}
	}
	if fail != nil {
		if err := fail(*in.Key); err != nil {
			return nil, err
		}
	}
	body, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.objects[*in.Key] = body
	s.mu.Unlock()
	return &s3.PutObjectOutput{}, nil
}

func (s *memStore) HeadBucket(ctx context.Context, in *s3.HeadBucketInput, _ ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	s.mu.Lock()
	stall := s.stall
	s.mu.Unlock()
	if stall {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.release:
		}
	}
	return &s3.HeadBucketOutput{}, nil
}

func (s *memStore) keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.objects))
	for key := range s.objects {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func (s *memStore) view(t *testing.T, key string) map[string]any {
	t.Helper()
	s.mu.Lock()
	body, ok := s.objects[key]
	s.mu.Unlock()
	if !ok {
		t.Fatalf("missing object %s", key)
	}
	var view map[string]any
	if err := json.Unmarshal(body, &view); err != nil {
		t.Fatal(err)
	}
	return view
}

func newCounter(t *testing.T) (metric.Int64Counter, func() map[string]int64) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	counter, err := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test").Int64Counter("jammy_portal_publish")
	if err != nil {
		t.Fatal(err)
	}
	return counter, func() map[string]int64 {
		var data metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &data); err != nil {
			t.Fatal(err)
		}
		counts := map[string]int64{}
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					result, _ := point.Attributes.Value("result")
					counts[result.AsString()] = point.Value
				}
			}
		}
		return counts
	}
}

func tenantRows() [][]any {
	return [][]any{
		{"team-1", "a", 2, 3, 1, 5},
		{"team-1", "c", 2, 5, 1, 5},
		{"team-2", "b", 2, 4, 1, 5},
	}
}

func suffix(minute time.Time) string { return minute.Format("200601021504") }

func TestPublishesPerTenant(t *testing.T) {
	store := newStore()
	counter, counts := newCounter(t)
	db := &fakeDB{rows: tenantRows()}
	publisher := New(db, store, bucket, "", "portal", counter)
	now := testMinute.Add(time.Minute + 15*time.Second)

	if result := publisher.PublishOnce(t.Context(), now); result != "ok" {
		t.Fatalf("result=%s", result)
	}
	want := []string{
		"portal/team-1/1m/" + suffix(testMinute) + ".json", "portal/team-1/latest.json",
		"portal/team-2/1m/" + suffix(testMinute) + ".json", "portal/team-2/latest.json",
	}
	if got := store.keys(); !slices.Equal(got, want) {
		t.Fatalf("keys=%v want %v", got, want)
	}
	if !db.minutes[0].Equal(testMinute) {
		t.Fatalf("queried minute %s", db.minutes[0])
	}
	if !bytes.Equal(store.objects[want[0]], store.objects[want[1]]) {
		t.Fatal("minute object and latest.json differ")
	}
	var got TenantView
	if err := json.Unmarshal(store.objects[want[1]], &got); err != nil {
		t.Fatal(err)
	}
	expected := TenantView{
		TenantID: "team-1", Minute: "2026-11-23T01:00:00+00:00", GeneratedAt: "2026-11-23T01:01:15+00:00",
		Assets: []AssetSummary{
			{AssetID: "a", Count: 2, AvgKW: 3, MinKW: 1, MaxKW: 5},
			{AssetID: "c", Count: 2, AvgKW: 5, MinKW: 1, MaxKW: 5},
		},
	}
	if got.TenantID != expected.TenantID || got.Minute != expected.Minute ||
		got.GeneratedAt != expected.GeneratedAt || !slices.Equal(got.Assets, expected.Assets) {
		t.Fatalf("view=%+v want %+v", got, expected)
	}
	if c := counts(); c["ok"] != 1 || len(c) != 1 {
		t.Fatalf("counts=%v", c)
	}
}

func TestEncodingKeepsNonASCIIAndHasNoTrailingNewline(t *testing.T) {
	body, err := encode(TenantView{TenantID: "팀<1>", Assets: []AssetSummary{}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"tenant_id":"팀<1>"`) || strings.HasSuffix(string(body), "\n") {
		t.Fatalf("body=%s", body)
	}
}

func TestIsoformatMatchesPython(t *testing.T) {
	for in, want := range map[time.Time]string{
		testMinute:                             "2026-11-23T01:00:00+00:00",
		testMinute.Add(1500 * time.Nanosecond): "2026-11-23T01:00:00.000001+00:00",
		testMinute.In(time.FixedZone("KST", 9*3600)).Add(120 * time.Millisecond): "2026-11-23T01:00:00.120000+00:00",
	} {
		if got := isoformat(in); got != want {
			t.Fatalf("isoformat(%s)=%s want %s", in, got, want)
		}
	}
}

func TestRepublishSameMinuteOverwrites(t *testing.T) {
	store := newStore()
	counter, _ := newCounter(t)
	publisher := New(&fakeDB{rows: tenantRows()}, store, bucket, "", "reports", counter)
	now := testMinute.Add(time.Minute + 10*time.Second)

	if result := publisher.PublishOnce(t.Context(), now); result != "ok" {
		t.Fatalf("result=%s", result)
	}
	first := store.keys()
	before := store.view(t, "reports/team-1/latest.json")
	if result := publisher.PublishOnce(t.Context(), now.Add(10*time.Second)); result != "ok" {
		t.Fatalf("result=%s", result)
	}
	if got := store.keys(); !slices.Equal(got, first) || len(got) != 4 {
		t.Fatalf("keys=%v first=%v", got, first)
	}
	for _, key := range first {
		if !strings.HasPrefix(key, "reports/") {
			t.Fatalf("key %s", key)
		}
	}
	after := store.view(t, "reports/team-1/latest.json")
	if after["generated_at"] == before["generated_at"] || after["minute"] != before["minute"] {
		t.Fatalf("before=%v after=%v", before, after)
	}
}

func TestNoDataSkips(t *testing.T) {
	store := newStore()
	counter, counts := newCounter(t)
	publisher := New(&fakeDB{}, store, bucket, "", "portal", counter)
	if result := publisher.PublishOnce(t.Context(), testMinute.Add(3*time.Minute)); result != "skipped" {
		t.Fatalf("result=%s", result)
	}
	if len(store.puts) != 0 {
		t.Fatalf("puts=%v", store.puts)
	}
	if c := counts(); c["skipped"] != 1 || len(c) != 1 {
		t.Fatalf("counts=%v", c)
	}
}

func TestDatabaseFailureCountsErrorAndRetries(t *testing.T) {
	counter, counts := newCounter(t)
	db := &fakeDB{err: errors.New("connection refused")}
	publisher := New(db, newStore(), bucket, "", "portal", counter)
	now := testMinute.Add(time.Minute + settleDelay)
	if result := publisher.PublishOnce(t.Context(), now); result != "error" {
		t.Fatalf("result=%s", result)
	}
	db.err = nil
	if result := publisher.PublishOnce(t.Context(), now.Add(2*time.Minute)); result != "skipped" {
		t.Fatalf("result=%s", result)
	}
	if !db.minutes[1].Equal(testMinute) || counts()["error"] != 1 {
		t.Fatalf("minutes=%v counts=%v", db.minutes, counts())
	}
}

// blockingDB blocks every query until its context ends.
type blockingDB struct{}

func (blockingDB) Query(ctx context.Context, _ string, _ ...any) (pgx.Rows, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestStalledQueryTimesOutAndLogsMinute(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	counter, counts := newCounter(t)
	publisher := New(blockingDB{}, newStore(), bucket, "", "portal", counter)
	publisher.queryTimeout = 50 * time.Millisecond
	started := time.Now()
	if result := publisher.PublishOnce(t.Context(), testMinute.Add(time.Minute+settleDelay)); result != "error" {
		t.Fatalf("result=%s", result)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("stalled query took %s", elapsed)
	}
	if publisher.retryMinute == nil || !publisher.retryMinute.Equal(testMinute) || counts()["error"] != 1 {
		t.Fatalf("retry=%v counts=%v", publisher.retryMinute, counts())
	}
	line := logs.String()
	for _, want := range []string{"minute=2026-11-23T01:00:00+00:00", `error="context deadline exceeded"`} {
		if !strings.Contains(line, want) {
			t.Fatalf("log %q lacks %q", line, want)
		}
	}
}

func TestS3FailureCountsErrorAndRetries(t *testing.T) {
	store := newStore()
	var once sync.Once
	store.fail = func(string) (err error) {
		once.Do(func() { err = errors.New("InternalError") })
		return err
	}
	counter, counts := newCounter(t)
	publisher := New(&fakeDB{rows: tenantRows()}, store, bucket, "", "portal", counter)
	now := testMinute.Add(time.Minute + 50*time.Second)

	if result := publisher.PublishOnce(t.Context(), now); result != "error" {
		t.Fatalf("result=%s", result)
	}
	if result := publisher.PublishOnce(t.Context(), now.Add(20*time.Second)); result != "ok" {
		t.Fatalf("result=%s", result)
	}
	if c := counts(); c["error"] != 1 || c["ok"] != 1 {
		t.Fatalf("counts=%v", c)
	}
	if len(store.keys()) != 4 || store.view(t, "portal/team-1/latest.json")["minute"] != "2026-11-23T01:00:00+00:00" {
		t.Fatalf("keys=%v", store.keys())
	}
}

func TestLatestNotUpdatedWhenMinuteObjectFails(t *testing.T) {
	store := newStore()
	store.fail = func(key string) error {
		if key == "portal/team-2/1m/"+suffix(testMinute)+".json" {
			return errors.New("InternalError")
		}
		return nil
	}
	counter, _ := newCounter(t)
	publisher := New(&fakeDB{rows: tenantRows()}, store, bucket, "", "portal", counter)
	if result := publisher.PublishOnce(t.Context(), testMinute.Add(time.Minute+settleDelay)); result != "error" {
		t.Fatalf("result=%s", result)
	}
	for _, key := range store.puts {
		if strings.HasSuffix(key, "latest.json") {
			t.Fatalf("latest.json put attempted after minute failure: %v", store.puts)
		}
	}
	if publisher.retryMinute == nil || !publisher.retryMinute.Equal(testMinute) || publisher.LastMinute != nil {
		t.Fatalf("retry=%v last=%v", publisher.retryMinute, publisher.LastMinute)
	}
}

func TestPublishesWithS3Prefix(t *testing.T) {
	for _, tc := range []struct{ s3Prefix, portalPrefix, want string }{
		{"/site-a/", "portal", "site-a/portal"},
		{"site-a/", "", "site-a"},
		{"", "/portal/", "portal"},
		{"", "", ""},
	} {
		store := newStore()
		counter, _ := newCounter(t)
		publisher := New(&fakeDB{rows: tenantRows()[:1]}, store, bucket, tc.s3Prefix, tc.portalPrefix, counter)
		if publisher.Prefix() != tc.want {
			t.Fatalf("prefix(%q,%q)=%q want %q", tc.s3Prefix, tc.portalPrefix, publisher.Prefix(), tc.want)
		}
		if result := publisher.PublishOnce(t.Context(), testMinute.Add(time.Minute+settleDelay)); result != "ok" {
			t.Fatalf("result=%s", result)
		}
		base := "team-1"
		if tc.want != "" {
			base = tc.want + "/team-1"
		}
		want := []string{base + "/1m/" + suffix(testMinute) + ".json", base + "/latest.json"}
		if got := store.keys(); !slices.Equal(got, want) {
			t.Fatalf("keys=%v want %v", got, want)
		}
	}
}

func TestS3ReadyBoundsStalledBucketCheck(t *testing.T) {
	store := newStore()
	store.stall = true
	probe := admin.New(0, map[string]func(context.Context) bool{"s3": S3Ready(store, bucket)})
	status := func() int {
		response := httptest.NewRecorder()
		probe.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		return response.Code
	}
	started := time.Now()
	if code := status(); code != http.StatusServiceUnavailable {
		t.Fatalf("stalled readyz=%d", code)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("stalled readyz took %s", elapsed)
	}
	store.mu.Lock()
	store.stall = false
	store.mu.Unlock()
	if code := status(); code != http.StatusOK {
		t.Fatalf("recovered readyz=%d", code)
	}
}

func TestS3UploadTimeoutCountsErrorAndRetries(t *testing.T) {
	if uploadTimeout <= 0 {
		t.Fatal("upload timeout must be positive")
	}
	store := newStore()
	store.stall = true
	counter, counts := newCounter(t)
	publisher := New(&fakeDB{rows: tenantRows()[:1]}, store, bucket, "", "portal", counter)
	publisher.uploadTimeout = 50 * time.Millisecond
	now := testMinute.Add(time.Minute + 10*time.Second)

	started := time.Now()
	for range 2 {
		if result := publisher.PublishOnce(t.Context(), now); result != "error" {
			t.Fatalf("result=%s", result)
		}
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("timed-out uploads took %s", elapsed)
	}
	if len(store.puts) != 2 || len(store.objects) != 0 {
		t.Fatalf("puts=%v objects=%v", store.puts, store.keys())
	}
	if publisher.retryMinute == nil || !publisher.retryMinute.Equal(testMinute) {
		t.Fatalf("retry=%v", publisher.retryMinute)
	}

	store.mu.Lock()
	store.stall = false
	store.mu.Unlock()
	if result := publisher.PublishOnce(t.Context(), now.Add(20*time.Second)); result != "ok" {
		t.Fatalf("result=%s", result)
	}
	if publisher.retryMinute != nil {
		t.Fatalf("retry=%v", publisher.retryMinute)
	}
	if c := counts(); c["error"] != 2 || c["ok"] != 1 {
		t.Fatalf("counts=%v", c)
	}
	if store.view(t, "portal/team-1/latest.json")["minute"] != "2026-11-23T01:00:00+00:00" {
		t.Fatal("latest.json has the wrong minute")
	}
}

func TestNoGoroutineLeakAfterTimeout(t *testing.T) {
	store := newStore()
	store.stall = true
	counter, _ := newCounter(t)
	rows := [][]any{}
	for i := range 20 {
		rows = append(rows, []any{"team-" + string(rune('a'+i)), "a", 1, 1, 1, 1})
	}
	publisher := New(&fakeDB{rows: rows}, store, bucket, "", "portal", counter)
	publisher.uploadTimeout = 20 * time.Millisecond
	baseline := runtime.NumGoroutine()
	for range 3 {
		if result := publisher.PublishOnce(t.Context(), testMinute.Add(time.Minute)); result != "error" {
			t.Fatalf("result=%s", result)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseline {
		if time.Now().After(deadline) {
			t.Fatalf("goroutines=%d baseline=%d", runtime.NumGoroutine(), baseline)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	var stdout, stderr bytes.Buffer
	cmd := exec.Command("docker", args...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("docker %v: %v: %s%s", args, err, stderr.String(), stdout.String())
	}
	return strings.TrimSpace(stdout.String())
}

func postgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	id := docker(t, "run", "-d", "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=test",
		"--tmpfs", "/var/lib/postgresql/data", "postgres:17.12-trixie")
	t.Cleanup(func() { docker(t, "rm", "-f", id) })
	addr := docker(t, "port", id, "5432/tcp")
	pool, err := pgxpool.New(t.Context(), "postgres://postgres:test@"+addr+"/postgres?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	deadline := time.Now().Add(60 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err := pool.Ping(ctx)
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("postgres did not become ready: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	schema, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "contracts", "db", "migrations", "0001_init.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), string(schema)); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestLoadQueryOrdersByTenantAsset(t *testing.T) {
	pool := postgres(t)
	minute := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	_, err := pool.Exec(t.Context(), `INSERT INTO jammy.assets VALUES
		('a','team-1','solar',10), ('b','team-2','solar',10),
		('c','team-1','solar',10), ('old','old-team','solar',10), ('z','team-0','synth-small',10)`)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		profile, key string
		minute       time.Time
		count        int
		sum          float64
	}{
		{"solar", "c", minute, 2, 10},
		{"solar", "a", minute, 2, 6},
		{"solar", "b", minute, 2, 8},
		{"solar", "a", minute.Add(time.Minute), 2, 90},
		{"solar", "old", minute.Add(-time.Minute), 2, 6},
		{"solar", "unknown", minute, 2, 12},
		{"solar", "z", minute, 2, 12},
		{"synth-small", "z", minute, 0, 0},
	} {
		_, err := pool.Exec(t.Context(),
			`INSERT INTO jammy.summary_1m (profile,routing_key,minute,count,sum,min,max) VALUES ($1,$2,$3,$4,$5,1,5)`,
			row.profile, row.key, row.minute, row.count, row.sum)
		if err != nil {
			t.Fatal(err)
		}
	}

	counter, _ := newCounter(t)
	store := newStore()
	publisher := New(PoolQuerier{Pool: pool}, store, bucket, "", "portal", counter)
	tenants, err := loadMinute(t.Context(), publisher.db, minute, minute.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, tenant := range tenants {
		for _, asset := range tenant.Assets {
			got = append(got, tenant.TenantID+"/"+asset.AssetID)
		}
	}
	if want := []string{"team-1/a", "team-1/c", "team-2/b"}; !slices.Equal(got, want) {
		t.Fatalf("rows=%v want %v", got, want)
	}
	if a := tenants[0].Assets[0]; a != (AssetSummary{AssetID: "a", Count: 2, AvgKW: 3, MinKW: 1, MaxKW: 5}) {
		t.Fatalf("asset=%+v", a)
	}
	if pool.Stat().AcquiredConns() != 0 {
		t.Fatal("query did not release its connection")
	}

	if result := publisher.PublishOnce(t.Context(), minute.Add(time.Minute+15*time.Second)); result != "ok" {
		t.Fatalf("result=%s", result)
	}
	if len(store.keys()) != 4 {
		t.Fatalf("keys=%v", store.keys())
	}
	if result := publisher.PublishOnce(t.Context(), minute.Add(4*time.Minute)); result != "ok" {
		t.Fatalf("next minute result=%s", result)
	}
	if result := publisher.PublishOnce(t.Context(), minute.Add(4*time.Minute)); result != "skipped" {
		t.Fatalf("empty minute result=%s", result)
	}
}

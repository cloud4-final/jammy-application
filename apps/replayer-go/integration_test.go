package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/klauspost/compress/zstd"
	nserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/parquet-go/parquet-go"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"
)

var testSecret = []byte("replay-secret")

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// fakeIngest is a Site A ingest that checks the replay contract and answers
// with a receipt. reject[batchID] events of a batch are reported rejected.
type fakeIngest struct {
	*httptest.Server
	mu     sync.Mutex
	posts  []string
	reject map[string]int
	dup    map[string]bool
	down   int // answer 503 to this many requests first
}

func newIngest(t *testing.T) *fakeIngest {
	f := &fakeIngest{reject: map[string]int{}, dup: map[string]bool{}}
	auth := hmacauth.New(map[string][]byte{"replay": testSecret}, 300).WithHeaders(hmacauth.ReplayHeaders)
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		signed, code := auth.ValidateHeaders(r.Header)
		receivedMs, err := strconv.ParseInt(r.Header.Get(hmacauth.ReplayReceivedAtHeader), 10, 64)
		if code != "" || err != nil || r.URL.Path != batchPath || !signed.VerifyReplay(r.Method, r.URL.Path, body, receivedMs) {
			http.Error(w, "bad replay auth", http.StatusUnauthorized)
			return
		}
		f.mu.Lock()
		if f.down > 0 {
			f.down--
			f.mu.Unlock()
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		f.mu.Unlock()
		var batch pb.EventBatch
		check(t, proto.Unmarshal(decodeBody(t, r.Header.Get("Content-Encoding"), body), &batch))
		f.mu.Lock()
		defer f.mu.Unlock()
		f.posts = append(f.posts, batch.BatchId)
		rejected := f.reject[batch.BatchId]
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(ingestReceipt{
			BatchID: batch.BatchId, Accepted: len(batch.Events) - rejected, Rejected: rejected, Duplicate: f.dup[batch.BatchId],
		})
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeIngest) Posts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.posts...)
}

func decodeBody(t *testing.T, encoding string, body []byte) []byte {
	if encoding != "zstd" {
		return body
	}
	dec, err := zstd.NewReader(nil)
	check(t, err)
	defer dec.Close()
	out, err := dec.DecodeAll(body, nil)
	check(t, err)
	return out
}

type fixture struct {
	t     *testing.T
	js    jetstream.JetStream
	raw   jetstream.Stream
	lease *fakeLease
	a2    *fakeIngest
	a1URL string // an address where nothing listens: A1 is down
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	server, err := nserver.NewServer(&nserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoSigs: true})
	check(t, err)
	go server.Start()
	t.Cleanup(func() { server.Shutdown(); server.WaitForShutdown() })
	if !server.ReadyForConnections(5 * time.Second) {
		t.Fatal("embedded JetStream did not start")
	}
	nc, err := nats.Connect(server.ClientURL())
	check(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	check(t, err)
	// raw-b as v3.1 configures it: limits retention, no max age, discard new.
	raw, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: "raw-b", Subjects: []string{"jammy.raw.raw-b"}, Retention: jetstream.LimitsPolicy,
		Discard: jetstream.DiscardNew, MaxBytes: 64 << 20, Storage: jetstream.FileStorage,
	})
	check(t, err)
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	return &fixture{
		t: t, js: js, raw: raw, a2: newIngest(t), a1URL: down.URL,
		lease: &fakeLease{item: leaseItem("site-a", 7, time.Now().Add(time.Hour).Unix())},
	}
}

// publish stores a batch as ingest-b does; compressed batches use zstd.
func (f *fixture) publish(id string, received time.Time, compressed bool, events ...string) {
	f.t.Helper()
	batch := &pb.EventBatch{BatchId: id, ProducerId: "plant"}
	for _, e := range events {
		batch.Events = append(batch.Events, &pb.Event{EventId: e, RoutingKey: "asset", Profile: "synth-small", SchemaVersion: 1,
			EventTimeUnixMs: received.UnixMilli()})
	}
	data, err := proto.Marshal(batch)
	check(f.t, err)
	msg := nats.NewMsg("jammy.raw.raw-b")
	msg.Header.Set("Nats-Msg-Id", id)
	msg.Header.Set("Content-Type", "application/x-protobuf")
	msg.Header.Set("Jammy-Ingest-Id", "ingest-b")
	msg.Header.Set("Jammy-Received-At-Ms", strconv.FormatInt(received.UnixMilli(), 10))
	if compressed {
		enc, err := zstd.NewWriter(nil)
		check(f.t, err)
		data = enc.EncodeAll(data, nil)
		check(f.t, enc.Close())
		msg.Header.Set("Content-Encoding", "zstd")
	}
	msg.Data = data
	_, err = f.js.PublishMsg(f.t.Context(), msg)
	check(f.t, err)
}

func (f *fixture) settings(targets ...string) settings {
	return settings{
		stream: "raw-b", consumer: "replayer", bucket: "replay-receipts", targets: targets, secret: testSecret,
		interval: 20 * time.Millisecond, holder: "site-a", table: "lease", keyName: "lease_id", keyValue: "db-primary",
	}
}

func (f *fixture) replayer(targets ...string) (*replayer, error) {
	r, err := newReplayer(f.t.Context(), f.js, f.settings(targets...), f.lease, noop.NewMeterProvider().Meter("test"))
	if r != nil {
		r.retry = 50 * time.Millisecond
	}
	return r, err
}

func (f *fixture) receipts() map[uint64]Receipt {
	f.t.Helper()
	kv, err := f.js.KeyValue(f.t.Context(), "replay-receipts")
	check(f.t, err)
	keys, err := kv.Keys(f.t.Context())
	if errors.Is(err, jetstream.ErrNoKeysFound) {
		return map[uint64]Receipt{}
	}
	check(f.t, err)
	out := map[uint64]Receipt{}
	for _, key := range keys {
		entry, err := kv.Get(f.t.Context(), key)
		check(f.t, err)
		var r Receipt
		check(f.t, json.Unmarshal(entry.Value(), &r))
		out[r.Seq] = r
	}
	return out
}

// streamMsgs proves the replayer never deletes from raw-b.
func (f *fixture) streamMsgs() uint64 {
	f.t.Helper()
	info, err := f.raw.Info(f.t.Context())
	check(f.t, err)
	return info.State.Msgs
}

func TestReplayA1DownA2Up(t *testing.T) {
	f := newFixture(t)
	old := time.Now().Add(-10 * time.Minute)
	f.publish("b1", old, false, "e1", "e2")
	f.publish("b2", old, true, "e3")
	f.publish("b3", old, false, "e4")
	f.a2.dup["b3"] = true
	r, err := f.replayer(f.a1URL, f.a2.URL)
	check(t, err)
	start := time.Now()
	check(t, r.Run(t.Context()))
	if got := f.a2.Posts(); strings.Join(got, ",") != "b1,b2,b3" {
		t.Fatalf("A2 posts = %v", got)
	}
	// Each message tries A1 then A2: 6 POST attempts at least 20 ms apart.
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Fatalf("rate limit not applied: %v", elapsed)
	}
	receipts := f.receipts()
	if len(receipts) != 3 || receipts[1].Target != f.a2.URL || *receipts[1].Accepted != 2 || receipts[1].Events != 2 ||
		receipts[1].ReceivedAtMs != old.UnixMilli() || receipts[2].BatchID != "b2" {
		t.Fatalf("receipts = %+v", receipts)
	}
	if !receipts[3].Duplicate || receipts[3].Accepted != nil || receipts[3].Rejected != nil {
		t.Fatalf("duplicate receipt must record unknown counts: %+v", receipts[3])
	}
	if n := f.streamMsgs(); n != 3 {
		t.Fatalf("raw-b holds %d messages after replay, want 3", n)
	}
	// One lease read at start and one before each of the 6 POST attempts.
	if f.lease.gets != 7 {
		t.Fatalf("lease reads = %d, want 7", f.lease.gets)
	}
}

func TestReplayAllTargetsDownRetries(t *testing.T) {
	f := newFixture(t)
	f.publish("b1", time.Now(), false, "e1")
	r, err := f.replayer(f.a1URL)
	check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	if err := r.Run(ctx); err == nil {
		t.Fatal("Run finished while every target was down")
	}
	if len(f.receipts()) != 0 || f.streamMsgs() != 1 {
		t.Fatal("a receipt was stored or a message removed while every target was down")
	}
}

// TestReplayWaitsLongerThanFetchForTarget keeps the last message while A is
// down for longer than one fetch wait (2 s), then replays it.
func TestReplayWaitsLongerThanFetchForTarget(t *testing.T) {
	f := newFixture(t)
	f.publish("b1", time.Now(), false, "e1")
	f.a2.down = 2
	r, err := f.replayer(f.a2.URL)
	check(t, err)
	r.retry = 2500 * time.Millisecond
	check(t, r.Run(t.Context()))
	if got := f.a2.Posts(); len(got) != 1 || len(f.receipts()) != 1 {
		t.Fatalf("posts %v, receipts %d", got, len(f.receipts()))
	}
}

func TestReplayExpiredLeaseAborts(t *testing.T) {
	f := newFixture(t)
	f.publish("b1", time.Now(), false, "e1")
	f.lease.item = leaseItem("site-a", 7, time.Now().Add(-time.Second).Unix())
	if _, err := f.replayer(f.a2.URL); !errors.Is(err, ErrLease) {
		t.Fatalf("expired lease: err = %v", err)
	}
	if len(f.a2.Posts()) != 0 {
		t.Fatal("posted under an expired lease")
	}
}

func TestReplayLeaseChangeMidRunAborts(t *testing.T) {
	for _, change := range []struct {
		name   string
		holder string
		epoch  int64
	}{{"holder", "site-b", 7}, {"epoch", "site-a", 8}} {
		t.Run(change.name, func(t *testing.T) {
			f := newFixture(t)
			for i := range 3 {
				f.publish("b"+strconv.Itoa(i+1), time.Now(), false, "e"+strconv.Itoa(i+1))
			}
			// Read 1 starts the run, read 2 precedes POST b1, read 3 precedes POST b2.
			f.lease.onGet = func(gets int, item map[string]types.AttributeValue) {
				if gets == 3 {
					changed := leaseItem(change.holder, change.epoch, time.Now().Add(time.Hour).Unix())
					for k, v := range changed {
						item[k] = v
					}
				}
			}
			r, err := f.replayer(f.a2.URL)
			check(t, err)
			if err := r.Run(t.Context()); !errors.Is(err, ErrLease) {
				t.Fatalf("Run = %v, want ErrLease", err)
			}
			if got := f.a2.Posts(); len(got) != 1 || len(f.receipts()) != 1 || f.streamMsgs() != 3 {
				t.Fatalf("posts %v, receipts %d, messages %d", got, len(f.receipts()), f.streamMsgs())
			}
		})
	}
}

func TestReplayRestartBetweenReceiptAndAck(t *testing.T) {
	f := newFixture(t)
	f.publish("b1", time.Now(), false, "e1")
	f.publish("b2", time.Now(), false, "e2")
	r, err := f.replayer(f.a2.URL)
	check(t, err)
	// A run stored the receipt of seq 1 and stopped before its ACK.
	accepted := 1
	stored, _ := json.Marshal(Receipt{Seq: 1, BatchID: "b1", Events: 1, Target: "earlier", Accepted: &accepted})
	_, err = r.receipts.Put(t.Context(), "1", stored)
	check(t, err)
	// The restarted run reuses it: no second POST of b1.
	r, err = f.replayer(f.a2.URL)
	check(t, err)
	check(t, r.Run(t.Context()))
	if got := f.a2.Posts(); strings.Join(got, ",") != "b2" {
		t.Fatalf("posts after restart = %v, want only b2", got)
	}
	if receipts := f.receipts(); receipts[1].Target != "earlier" || receipts[2].Target != f.a2.URL {
		t.Fatalf("receipts = %+v", receipts)
	}
	info, err := r.consumer.Info(t.Context())
	check(t, err)
	if info.AckFloor.Stream != 2 || info.NumPending != 0 {
		t.Fatalf("consumer ack floor %d pending %d", info.AckFloor.Stream, info.NumPending)
	}
}

func TestReplayRefusesInterestStream(t *testing.T) {
	f := newFixture(t)
	_, err := f.js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: "raw-i", Subjects: []string{"jammy.raw.raw-i"}, Retention: jetstream.InterestPolicy,
	})
	check(t, err)
	s := f.settings(f.a2.URL)
	s.stream = "raw-i"
	if _, err := newReplayer(t.Context(), f.js, s, f.lease, noop.NewMeterProvider().Meter("test")); err == nil ||
		!strings.Contains(err.Error(), "retention") {
		t.Fatalf("interest stream accepted: %v", err)
	}
}

// TestReconcile runs a replay, then reconciles raw-b against a temporary
// PostgreSQL and a Parquet directory.
func TestReconcile(t *testing.T) {
	f := newFixture(t)
	now := time.Now()
	f.publish("ok", now, false, "ok1", "ok2")
	f.publish("partial", now, false, "p1", "p2") // A rejects one at replay
	f.publish("old-claim", now, false, "o1")     // A claimed it before the replay (earlier lane)
	f.publish("missing", now, false, "m1")       // processor never claimed it
	f.publish("gap", now, false, "g1", "g2")     // claimed, but g2 is not archived
	f.a2.reject["partial"] = 1
	r, err := f.replayer(f.a2.URL)
	check(t, err)
	check(t, r.Run(t.Context()))

	pool := postgres(t)
	_, err = pool.Exec(t.Context(), `INSERT INTO jammy.processed_batches (consumer, batch_id, processed_at) VALUES
		('processor','ok',now()), ('processor','partial',now()), ('processor','gap',now()),
		('processor','old-claim',now() - interval '1 hour'), ('other','missing',now())`)
	check(t, err)
	dir := t.TempDir()
	type row struct {
		EventID string `parquet:"event_id"`
	}
	check(t, parquet.WriteFile(filepath.Join(dir, "a.parquet"), []row{{"ok1"}, {"ok2"}, {"p1"}, {"o1"}, {"m1"}}))
	check(t, os.MkdirAll(filepath.Join(dir, "site=a"), 0o755))
	check(t, parquet.WriteFile(filepath.Join(dir, "site=a", "b.parquet"), []row{{"p2"}, {"g1"}}))
	archived, err := archivedEvents(dir)
	check(t, err)
	var out bytes.Buffer
	bad, err := reconcile(t.Context(), f.raw, r.receipts, pool, "processor", archived, &out)
	check(t, err)
	got := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if fields := strings.Split(line, "\t"); len(fields) == 5 {
			got[fields[1]] = fields[3]
		}
	}
	want := map[string]string{"ok": "OK", "partial": "UNVERIFIED", "old-claim": "UNVERIFIED", "missing": "MISSING", "gap": "MISSING"}
	for id, v := range want {
		if got[id] != v {
			t.Fatalf("%s: %s, want %s\n%s", id, got[id], v, out.String())
		}
	}
	if bad != 4 || !strings.Contains(out.String(), "# total OK=1 MISSING=2 UNVERIFIED=2") || f.streamMsgs() != 5 {
		t.Fatalf("bad = %d, messages %d\n%s", bad, f.streamMsgs(), out.String())
	}
}

func postgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	docker := func(args ...string) string {
		t.Helper()
		var stderr strings.Builder
		cmd := exec.Command("docker", args...)
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("docker %v: %v: %s", args, err, stderr.String())
		}
		return strings.TrimSpace(string(out))
	}
	id := docker("run", "-d", "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=test", "postgres:17.12-trixie")
	t.Cleanup(func() { docker("rm", "-f", id) })
	addr := docker("port", id, "5432/tcp")
	pool, err := pgxpool.New(t.Context(), "postgres://postgres:test@"+addr+"/postgres?sslmode=disable")
	check(t, err)
	t.Cleanup(pool.Close)
	for deadline := time.Now().Add(30 * time.Second); pool.Ping(t.Context()) != nil; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("PostgreSQL did not start")
		}
	}
	body, err := os.ReadFile("../../contracts/db/migrations/0001_init.up.sql")
	check(t, err)
	_, err = pool.Exec(t.Context(), string(body))
	check(t, err)
	return pool
}

func TestLoadSettings(t *testing.T) {
	keys := filepath.Join(t.TempDir(), "keys.json")
	check(t, os.WriteFile(keys, []byte(`{"replay":"s3cret"}`), 0o600))
	for k, v := range map[string]string{
		"SITE_ID": "site-b", "REPLAY_TARGETS": "http://10.100.7.10:31801/,http://10.100.7.20:31801",
		"REPLAY_KEYS_FILE": keys, "REPLAY_LEASE_HOLDER": "site-a", "LEASE_TABLE": "jammy-lease",
	} {
		t.Setenv(k, v)
	}
	cfg, err := load()
	check(t, err)
	if cfg.stream != "raw-b" || cfg.targets[0] != "http://10.100.7.10:31801" || string(cfg.secret) != "s3cret" ||
		cfg.interval != 200*time.Millisecond || cfg.keyValue != "db-primary" {
		t.Fatalf("settings = %+v", cfg)
	}
	t.Setenv("REPLAY_TARGETS", "10.100.7.10:31801")
	if _, err := load(); err == nil {
		t.Fatal("target without scheme accepted")
	}
	for _, bad := range []string{"http://10.100.7.10:31801/v1", "http://a?x=1", "ftp://a", "http://"} {
		t.Setenv("REPLAY_TARGETS", bad)
		if _, err := load(); err == nil {
			t.Fatalf("target %q accepted", bad)
		}
	}
	t.Setenv("REPLAY_TARGETS", "http://a")
	check(t, os.WriteFile(keys, []byte(`{"other":"x"}`), 0o600))
	if _, err := load(); err == nil {
		t.Fatal("key file without replay key accepted")
	}
}

package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/cursor"
	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/publish"
	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/tables"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/metric/noop"
)

// fixture is one test: an empty database with migrations 0001-0007 and a
// NATS server without evt-* streams. The tests share stream names, so they
// do not run in parallel. EVT_TEST_NATS must point at a disposable server.
type fixture struct {
	t    *testing.T
	db   *pgxpool.Pool
	nc   *nats.Conn
	js   jetstream.JetStream
	conf Config
}

func setup(t *testing.T) *fixture {
	t.Helper()
	dsn, natsURL := os.Getenv("EVT_TEST_DATABASE_URL"), os.Getenv("EVT_TEST_NATS")
	if dsn == "" || natsURL == "" {
		t.Skip("EVT_TEST_DATABASE_URL and EVT_TEST_NATS are required")
	}
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, dsn)
	must(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	name := fmt.Sprintf("evt_relay_test_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "CREATE DATABASE "+name)
	must(t, err)
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)") })
	cfg, err := pgxpool.ParseConfig(dsn)
	must(t, err)
	cfg.ConnConfig.Database = name
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	must(t, err)
	t.Cleanup(db.Close)
	migrations, err := filepath.Glob(filepath.Join("..", "..", "..", "..", "contracts", "db", "migrations", "*.up.sql"))
	must(t, err)
	slices.Sort(migrations)
	if len(migrations) < 7 || filepath.Base(migrations[6]) != "0007_evt_relay_cursor.up.sql" {
		t.Fatalf("migration 0007_evt_relay_cursor is missing: %v", migrations)
	}
	for _, path := range migrations {
		sql, err := os.ReadFile(path)
		must(t, err)
		_, err = db.Exec(ctx, string(sql))
		must(t, err)
	}

	nc, err := nats.Connect(natsURL)
	must(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	must(t, err)
	f := &fixture{t: t, db: db, nc: nc, js: js, conf: Config{
		Name: "evt-relay", Site: "a", StartMode: "all", Tables: tables.All(), BatchSize: 500,
		Lookback: 2 * time.Hour, PollInterval: 50 * time.Millisecond, StatusInterval: 50 * time.Millisecond,
		PrepareRetry: 100 * time.Millisecond, BatchTimeout: 10 * time.Second,
	}}
	f.dropStreams()
	t.Cleanup(f.dropStreams)
	return f
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) dropStreams() {
	for _, class := range tables.Classes {
		err := f.js.DeleteStream(context.Background(), tables.Stream(class))
		if err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			f.t.Fatal(err)
		}
	}
}

func (f *fixture) publisher(create bool) *publish.Publisher {
	return publish.New(f.js, f.nc.IsConnected, f.conf.Site, tables.Classes, create, 1, 72*time.Hour)
}

func (f *fixture) relay(create bool) *Relay {
	f.t.Helper()
	r, err := New(f.t.Context(), f.conf, f.db, f.publisher(create), noop.NewMeterProvider().Meter(""))
	must(f.t, err)
	return r
}

// prepared returns a relay whose streams exist.
func (f *fixture) prepared() *Relay {
	f.t.Helper()
	r := f.relay(true)
	must(f.t, r.pub.Prepare(f.t.Context()))
	return r
}

func (f *fixture) exec(sql string, args ...any) {
	f.t.Helper()
	_, err := f.db.Exec(f.t.Context(), sql, args...)
	must(f.t, err)
}

func (f *fixture) poll(r *Relay, table string, want int) {
	f.t.Helper()
	for _, spec := range r.cfg.Tables {
		if spec.Name == table {
			got, err := r.Poll(f.t.Context(), spec)
			must(f.t, err)
			if got != want {
				f.t.Fatalf("poll %s published %d, want %d", table, got, want)
			}
			return
		}
	}
	f.t.Fatalf("table %s not configured", table)
}

type event struct {
	ID     string
	Table  string         `json:"table"`
	SrcXid string         `json:"src_xid"`
	Key    map[string]any `json:"key"`
	Row    map[string]any `json:"row"`
}

// events returns every message of a class stream, oldest first.
func (f *fixture) events(class string) []event {
	f.t.Helper()
	ctx := f.t.Context()
	stream, err := f.js.Stream(ctx, tables.Stream(class))
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil // Run has not created it yet
	}
	must(f.t, err)
	info, err := stream.Info(ctx)
	must(f.t, err)
	var out []event
	for seq := info.State.FirstSeq; info.State.Msgs > 0 && seq <= info.State.LastSeq; seq++ {
		msg, err := stream.GetMsg(ctx, seq)
		must(f.t, err)
		if msg.Subject != tables.Subject(class, "a") {
			f.t.Fatalf("subject %s", msg.Subject)
		}
		var e event
		must(f.t, json.Unmarshal(msg.Data, &e))
		e.ID = msg.Header.Get("Nats-Msg-Id")
		out = append(out, e)
	}
	return out
}

func xid(t *testing.T, s string) uint64 {
	t.Helper()
	v, err := strconv.ParseUint(s, 10, 64)
	must(t, err)
	return v
}

func (f *fixture) instruction(id string) {
	f.t.Helper()
	f.exec(`INSERT INTO jammy.instructions
(instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source)
VALUES ($1, '\x7b7d'::bytea, 'sha', 25, now(), now() + interval '1 hour', 'accepted', 'https')`, id)
}

func TestInsertAndUpdate(t *testing.T) {
	f := setup(t)
	r := f.prepared()
	f.instruction("I-1")
	f.poll(r, "instructions", 1)
	f.exec("UPDATE jammy.instructions SET status = 'dispatching' WHERE instruction_id = 'I-1'")
	f.poll(r, "instructions", 1)
	f.poll(r, "instructions", 0)
	got := f.events(tables.Instruction)
	if len(got) != 2 || got[0].Row["status"] != "accepted" || got[1].Row["status"] != "dispatching" {
		t.Fatalf("events = %+v", got)
	}
	if xid(t, got[1].SrcXid) <= xid(t, got[0].SrcXid) {
		t.Fatalf("src_xid did not grow: %s then %s", got[0].SrcXid, got[1].SrcXid)
	}
	if got[0].Row["body_b64"] != "e30=" || got[0].Row["target_reduction_kw"] != "25.000" || got[0].Row["lease_epoch"] != nil {
		t.Fatalf("row encoding = %+v", got[0].Row)
	}
}

func TestCommitOrderInversion(t *testing.T) {
	f := setup(t)
	r := f.prepared()
	f.instruction("I-1")
	f.poll(r, "instructions", 1)
	const insert = `INSERT INTO jammy.commands
(command_id, instruction_id, asset_id, reduction_kw, generation, epoch, status)
VALUES (gen_random_uuid(), 'I-1', $1, 1, 1, 1, 'pending')`
	older, err := f.db.Begin(t.Context())
	must(t, err)
	defer func() { _ = older.Rollback(context.Background()) }()
	_, err = older.Exec(t.Context(), insert, "asset-1")
	must(t, err)
	f.exec(insert, "asset-2")
	f.poll(r, "commands", 0)
	must(t, older.Commit(t.Context()))
	f.poll(r, "commands", 2)
	f.poll(r, "commands", 0)
	var commands []event
	for _, e := range f.events(tables.Instruction) {
		if e.Table == "commands" {
			commands = append(commands, e)
		}
	}
	if len(commands) != 2 || commands[0].Row["sent_at"] != nil {
		t.Fatalf("commands = %+v", commands)
	}
}

func TestKeysetBatches(t *testing.T) {
	f := setup(t)
	f.conf.BatchSize = 2
	r := f.prepared()
	f.instruction("I-1")
	tx, err := f.db.Begin(t.Context())
	must(t, err)
	for i := range 5 {
		_, err := tx.Exec(t.Context(), `INSERT INTO jammy.compliance
(instruction_id, asset_id, expected_kw, observed_reduction_kw, verdict) VALUES ('I-1', $1, 1, 1, 'met')`, fmt.Sprintf("asset-%d", i))
		must(t, err)
	}
	must(t, tx.Commit(t.Context()))
	f.poll(r, "compliance", 2)
	f.poll(r, "compliance", 2)
	f.poll(r, "compliance", 1)
	f.poll(r, "compliance", 0)
	ids := map[string]bool{}
	for _, e := range f.events(tables.Instruction) {
		ids[e.ID] = true
	}
	if len(ids) != 5 {
		t.Fatalf("distinct message ids = %d, want 5", len(ids))
	}
}

func TestCrashRepublishIsDuplicate(t *testing.T) {
	f := setup(t)
	r := f.prepared()
	f.instruction("I-1")
	spec := tables.All()[0]
	r.afterPublish = func() error { return errors.New("crash before cursor update") }
	if _, err := r.Poll(t.Context(), spec); err == nil {
		t.Fatal("expected the hook error")
	}
	first := f.events(tables.Instruction)
	r.afterPublish = nil
	c, err := cursor.Load(t.Context(), f.db, "evt-relay", spec.Name, "0")
	must(t, err)
	if c.Xid != "0" {
		t.Fatalf("cursor moved before the cursor update: %+v", c)
	}
	f.poll(r, "instructions", 1)
	again := f.events(tables.Instruction)
	if len(first) != 1 || len(again) != 1 || first[0].ID != again[0].ID {
		t.Fatalf("republish was not deduplicated: %+v then %+v", first, again)
	}
	msg := nats.NewMsg(tables.Subject(tables.Instruction, "a"))
	msg.Header.Set("Nats-Msg-Id", first[0].ID)
	msg.Data = []byte("{}")
	duplicates, err := r.pub.Publish(t.Context(), []*nats.Msg{msg})
	must(t, err)
	if duplicates != 1 {
		t.Fatalf("duplicate acks = %d, want 1", duplicates)
	}
}

func TestCreateOnlyKeepsExistingStream(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	_, err := f.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "evt-instruction", Subjects: []string{"jammy.evt.instruction.*"},
		MaxAge: 72 * time.Hour, Replicas: 1, Discard: jetstream.DiscardNew, Storage: jetstream.FileStorage,
	})
	must(t, err)
	before := f.streamConfig("evt-instruction")
	r := f.relay(true)
	must(t, r.pub.Prepare(ctx))
	if after := f.streamConfig("evt-instruction"); !reflect.DeepEqual(before, after) {
		t.Fatalf("stream config changed:\n%+v\n%+v", before, after)
	}
}

func (f *fixture) streamConfig(name string) jetstream.StreamConfig {
	f.t.Helper()
	stream, err := f.js.Stream(f.t.Context(), name)
	must(f.t, err)
	info, err := stream.Info(f.t.Context())
	must(f.t, err)
	return info.Config
}

func TestCreateDisabledWaitsForStreams(t *testing.T) {
	f := setup(t)
	r := f.relay(false)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	time.Sleep(300 * time.Millisecond)
	if r.pub.Check(t.Context()) || r.pub.Prepared() {
		t.Fatal("ready without streams")
	}
	if _, err := f.js.Stream(t.Context(), "evt-instruction"); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatalf("stream was created: %v", err)
	}
	must(t, f.publisher(true).Prepare(t.Context()))
	deadline := time.Now().Add(30 * time.Second)
	for !r.pub.Check(t.Context()) || !r.pub.Prepared() {
		if time.Now().After(deadline) {
			t.Fatal("not ready 30s after the streams were created")
		}
		time.Sleep(200 * time.Millisecond)
	}
	cancel()
	must(t, <-done)
}

func TestSubjectMismatchStops(t *testing.T) {
	f := setup(t)
	_, err := f.js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: "evt-status", Subjects: []string{"jammy.evt.status.b"}, Replicas: 1, Storage: jetstream.FileStorage,
	})
	must(t, err)
	err = f.relay(true).Run(t.Context())
	if !errors.Is(err, publish.ErrSubjectMismatch) {
		t.Fatalf("Run = %v, want ErrSubjectMismatch", err)
	}
}

func TestSummaryAccumulatesAndLookback(t *testing.T) {
	f := setup(t)
	r := f.prepared()
	const upsert = `INSERT INTO jammy.summary_1m (profile, routing_key, minute, count, sum, min, max)
VALUES ('solar', $1, date_trunc('minute', now() - $2::interval), 1, 1.5, 1.5, 1.5)
ON CONFLICT (profile, routing_key, minute) DO UPDATE SET count = jammy.summary_1m.count + 1`
	f.exec(upsert, "r-now", "0 seconds")
	f.poll(r, "summary_1m", 1)
	f.exec(upsert, "r-now", "0 seconds")
	f.exec(upsert, "r-old", "3 hours")
	f.poll(r, "summary_1m", 1)
	got := f.events(tables.Status)
	if len(got) != 2 || got[0].Row["count"] != 1.0 || got[1].Row["count"] != 2.0 || got[1].Key["routing_key"] != "r-now" {
		t.Fatalf("events = %+v", got)
	}
}

func TestRowLockIsNotAnEvent(t *testing.T) {
	f := setup(t)
	r := f.prepared()
	f.exec("INSERT INTO jammy.site_lease_state VALUES ('site-a', true, 1, false, now())")
	f.poll(r, "site_lease_state", 1)
	tx, err := f.db.Begin(t.Context())
	must(t, err)
	_, err = tx.Exec(t.Context(), "SELECT * FROM jammy.site_lease_state FOR SHARE")
	must(t, err)
	_, err = tx.Exec(t.Context(), "SELECT pg_current_xact_id()")
	must(t, err)
	must(t, tx.Commit(t.Context()))
	f.poll(r, "site_lease_state", 0)
}

// runUntil runs the relay until want messages are in the instruction stream
// or the wait ends, then stops it and returns the messages.
func (f *fixture) runUntil(r *Relay, want int, wait time.Duration) []event {
	f.t.Helper()
	ctx, cancel := context.WithCancel(f.t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) && len(f.events(tables.Instruction)) < want {
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	must(f.t, <-done)
	return f.events(tables.Instruction)
}

func TestNoConsumerCursorRows(t *testing.T) {
	f := setup(t)
	f.instruction("I-1")
	f.runUntil(f.relay(true), 1, 10*time.Second)
	var n int
	must(t, f.db.QueryRow(t.Context(), "SELECT count(*) FROM jammy.consumer_cursor").Scan(&n))
	if n != 0 {
		t.Fatalf("consumer_cursor rows = %d, want 0", n)
	}
}

func TestShutdownFinishesBatch(t *testing.T) {
	f := setup(t)
	f.instruction("I-1")
	var rowXid string
	must(t, f.db.QueryRow(t.Context(), "SELECT jammy.evt_xid8(xmin)::text FROM jammy.instructions").Scan(&rowXid))
	f.conf.Tables = tables.All()[:1] // the hook below must fire on instructions
	r := f.relay(true)
	ctx, cancel := context.WithCancel(t.Context())
	r.afterPublish = func() error {
		cancel() // SIGTERM arrives after the acks, before the cursor update
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	select {
	case err := <-done:
		must(t, err)
	case <-time.After(25 * time.Second):
		t.Fatal("Run did not stop within SHUTDOWN_TIMEOUT")
	}
	c, err := cursor.Load(t.Context(), f.db, "evt-relay", "instructions", "0")
	must(t, err)
	if xid(t, c.Xid) <= xid(t, rowXid) || len(f.events(tables.Instruction)) != 1 {
		t.Fatalf("cursor %+v did not pass the acked row %s", c, rowXid)
	}
}

func TestStartMode(t *testing.T) {
	f := setup(t)
	for i := range 3 {
		f.instruction(fmt.Sprintf("I-%d", i))
	}
	f.conf.StartMode = "now"
	if got := f.runUntil(f.relay(true), 1, time.Second); len(got) != 0 {
		t.Fatalf("now published %d messages, want 0", len(got))
	}
	f.conf.StartMode, f.conf.Name = "all", "evt-relay-all"
	if got := f.runUntil(f.relay(true), 3, 10*time.Second); len(got) != 3 {
		t.Fatalf("all published %d messages, want 3", len(got))
	}
}

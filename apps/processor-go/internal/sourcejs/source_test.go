package sourcejs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/processor-go/internal/aggregate"
	"github.com/cloud4-final/jammy-application/apps/processor-go/internal/state"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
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

func launch(t *testing.T, port string, options ...string) string {
	t.Helper()
	id := docker(t, append([]string{"run", "-d", "-p", "127.0.0.1::" + port}, options...)...)
	t.Cleanup(func() { docker(t, "rm", "-f", id) })
	return docker(t, "port", id, port+"/tcp")
}

func TestJetStreamProcessor(t *testing.T) {
	ctx := t.Context()
	addr := launch(t, "5432", "-e", "POSTGRES_PASSWORD=test", "--tmpfs", "/var/lib/postgresql/data", "postgres:17.12-trixie")
	dsn := "postgres://postgres:test@" + addr + "/postgres?sslmode=disable"
	pool, err := pgxpool.New(ctx, dsn)
	must(t, err)
	t.Cleanup(pool.Close)
	deadline := time.Now().Add(90 * time.Second)
	for {
		check, cancel := context.WithTimeout(ctx, time.Second)
		err = pool.Ping(check)
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("PostgreSQL unavailable: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, name := range []string{"0001_init.up.sql", "0009_energy_profiles.up.sql", "0010_validate_energy_profiles.up.sql", "0011_processed_batch_source_evidence.up.sql"} {
		schema, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "contracts", "db", "migrations", name))
		must(t, err)
		_, err = pool.Exec(ctx, string(schema))
		must(t, err)
	}
	natsAddr := launch(t, "4222", "nats:2.15.3", "-js")
	var nc *nats.Conn
	for deadline := time.Now().Add(60 * time.Second); ; {
		nc, err = nats.Connect("nats://" + natsAddr)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	must(t, err)
	store := state.New(pool, "processor", 24*time.Hour, .5, nil)

	setup := func(t *testing.T, id string, count int) jetstream.Consumer {
		t.Helper()
		subject := "jammy.raw." + id
		stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: id, Subjects: []string{subject}})
		must(t, err)
		consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "processor", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Second})
		must(t, err)
		if count == 0 {
			return consumer
		}
		now := time.Now()
		batch := &pb.EventBatch{BatchId: id}
		for i := range count {
			batch.Events = append(batch.Events, &pb.Event{EventId: fmt.Sprintf("%s-%d", id, i), RoutingKey: id, Profile: "synth-small", SchemaVersion: 1, EventTimeUnixMs: now.UnixMilli()})
		}
		msg := nats.NewMsg(subject)
		msg.Data, err = proto.Marshal(batch)
		must(t, err)
		msg.Header.Set("Nats-Msg-Id", id)
		msg.Header.Set("Content-Type", "application/x-protobuf")
		msg.Header.Set("Jammy-Ingest-Id", "fixture")
		msg.Header.Set("Jammy-Received-At-Ms", strconv.FormatInt(now.UnixMilli(), 10))
		_, err = js.PublishMsg(ctx, msg)
		must(t, err)
		return consumer
	}
	fetch := func(t *testing.T, consumer jetstream.Consumer) jetstream.Msg {
		t.Helper()
		message, err := consumer.Next(jetstream.FetchMaxWait(15 * time.Second))
		must(t, err)
		return message
	}
	count := func(t *testing.T, id string, want int) {
		t.Helper()
		var actual int
		must(t, pool.QueryRow(ctx, "SELECT COALESCE(sum(count),0) FROM jammy.summary_1m WHERE routing_key=$1", id).Scan(&actual))
		if actual != want {
			t.Fatalf("%s rows: got %d, want %d", id, actual, want)
		}
	}

	t.Run("TestSummaryCountsMatchPublished", func(t *testing.T) {
		c := setup(t, "count", 10000)
		_, _, err := Process(ctx, store, []jetstream.Msg{fetch(t, c)}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison message") }, func(int) { t.Fatal("unexpected dead letter") })
		must(t, err)
		count(t, "count", 10000)
		var before int
		must(t, pool.QueryRow(ctx, "SELECT count(*) FROM jammy.latest_state WHERE routing_key=$1", "count").Scan(&before))
		if before != 0 {
			t.Fatal("latest_state written during summary transaction")
		}
		must(t, store.FlushLatest(ctx))
		must(t, pool.QueryRow(ctx, "SELECT count(*) FROM jammy.latest_state WHERE routing_key=$1", "count").Scan(&before))
		if before != 1 {
			t.Fatal("coalesced state was not flushed")
		}

	})

	t.Run("MixedEnergyStateKeepsChargeLevel", func(t *testing.T) {
		now := time.Now().UTC()
		solarPayload, err := proto.Marshal(&pb.SolarReading{AssetId: "fixture-solar", PowerKw: 42})
		must(t, err)
		payload, err := proto.Marshal(&pb.EssReading{AssetId: "fixture-ess", PowerKw: -25, SocPct: 0, CapacityKwh: 500})
		must(t, err)
		dcPayload, err := proto.Marshal(&pb.DatacenterReading{AssetId: "fixture-dc", PowerKw: 180})
		must(t, err)
		batch := &pb.EventBatch{BatchId: "mixed-energy", Events: []*pb.Event{
			{EventId: "mixed-solar", Profile: "solar", RoutingKey: "fixture-solar", SchemaVersion: 1, EventTimeUnixMs: now.UnixMilli(), Payload: solarPayload},
			{EventId: "mixed-ess", Profile: "ess", RoutingKey: "fixture-ess", SchemaVersion: 1, EventTimeUnixMs: now.UnixMilli(), Payload: payload},
			{EventId: "mixed-dc", Profile: "datacenter", RoutingKey: "fixture-dc", SchemaVersion: 1, EventTimeUnixMs: now.UnixMilli(), Payload: dcPayload},
		}}
		consumer := setup(t, "mixed-energy", 0)
		msg := nats.NewMsg("jammy.raw.mixed-energy")
		msg.Data, err = proto.Marshal(batch)
		must(t, err)
		msg.Header.Set("Nats-Msg-Id", batch.BatchId)
		msg.Header.Set("Content-Type", "application/x-protobuf")
		msg.Header.Set("Jammy-Received-At-Ms", strconv.FormatInt(now.UnixMilli(), 10))
		_, err = js.PublishMsg(ctx, msg)
		must(t, err)
		_, _, err = Process(ctx, store, []jetstream.Msg{fetch(t, consumer)}, 10, 64<<20, time.Minute,
			func() { t.Fatal("unexpected poison message") }, func(int) { t.Fatal("unexpected dead letter") })
		must(t, err)
		must(t, store.FlushLatest(ctx))
		count(t, "fixture-solar", 1)
		count(t, "fixture-ess", 1)
		count(t, "fixture-dc", 1)
		var power float64
		var soc *float64
		must(t, pool.QueryRow(ctx, "SELECT primary_value, soc_pct FROM jammy.latest_state WHERE routing_key='fixture-ess'").Scan(&power, &soc))
		if power != -25 || soc == nil || *soc != 0 {
			t.Fatalf("ESS state: power=%v soc=%v", power, soc)
		}
		must(t, pool.QueryRow(ctx, "SELECT primary_value, soc_pct FROM jammy.latest_state WHERE routing_key='fixture-dc'").Scan(&power, &soc))
		if power != 180 || soc != nil {
			t.Fatalf("datacenter state: power=%v soc=%v", power, soc)
		}
	})

	t.Run("TestLatestStateTiePreservesDeliveryOrder", func(t *testing.T) {
		first := aggregate.Event{Profile: "synth-small", RoutingKey: "delivery-order", Time: time.Now().UTC(), Value: 10}
		second := first
		second.Value = 20
		batches := []state.Batch{
			{ID: "z-delivered-first", Events: []aggregate.Event{first}},
			{ID: "a-delivered-second", Events: []aggregate.Event{second}},
		}
		_, err := store.Commit(ctx, batches)
		must(t, err)
		must(t, store.FlushLatest(ctx))
		var value float64
		must(t, pool.QueryRow(ctx, "SELECT primary_value FROM jammy.latest_state WHERE routing_key=$1", first.RoutingKey).Scan(&value))
		if value != first.Value {
			t.Fatalf("latest value = %v, want first delivered value %v", value, first.Value)
		}
	})

	t.Run("TestCommitTimesOutWaitingForPool", func(t *testing.T) {
		cfg := pool.Config()
		cfg.MaxConns = 1
		cfg.MinConns = 0
		blocked, err := pgxpool.NewWithConfig(ctx, cfg)
		must(t, err)
		defer blocked.Close()
		conn, err := blocked.Acquire(ctx)
		must(t, err)
		defer conn.Release()

		deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		blockedStore := state.New(blocked, "processor", time.Hour, .5, nil)
		_, err = blockedStore.Commit(deadline, []state.Batch{{ID: "pool-timeout"}})
		if !errors.Is(err, context.DeadlineExceeded) || deadline.Err() != nil {
			t.Fatalf("commit error = %v, outer context error = %v, want pool acquisition timeout", err, deadline.Err())
		}
	})

	t.Run("TestDropDetailsAndLatestCoalescing", func(t *testing.T) {
		minute := time.Now().UTC().Truncate(time.Minute)
		events := []aggregate.Event{
			{Profile: "synth-small", RoutingKey: "drop", Time: minute.Add(-time.Minute), Value: 100},
			{Profile: "synth-small", RoutingKey: "drop", Time: minute, Value: 10},
		}
		_, err := store.Commit(ctx, []state.Batch{{ID: "drop-check", Events: events}})
		must(t, err)
		_, err = store.Commit(ctx, []state.Batch{{ID: "drop-older", Events: events[:1]}})
		must(t, err)
		var details []byte
		must(t, pool.QueryRow(ctx, "SELECT details FROM jammy.incidents WHERE routing_key='drop' AND kind='drop'").Scan(&details))
		var values map[string]float64
		must(t, json.Unmarshal(details, &values))
		if len(values) != 3 || values["last_mean"] != 10 || values["window_mean"] != 55 || values["ratio"] != .5 {
			t.Fatalf("incorrect incident details %s", details)
		}
		must(t, store.FlushLatest(ctx))
		var latest float64
		must(t, pool.QueryRow(ctx, "SELECT primary_value FROM jammy.latest_state WHERE routing_key='drop'").Scan(&latest))
		if latest != 10 {
			t.Fatalf("latest value = %g", latest)
		}
	})

	t.Run("TestZeroWindowMeanRaisesNoDrop", func(t *testing.T) {
		minute := time.Now().UTC().Truncate(time.Minute)
		events := make([]aggregate.Event, 0, 5)
		for i := range 5 {
			events = append(events, aggregate.Event{Profile: "synth-small", RoutingKey: "zero-drop", Time: minute.Add(time.Duration(i-4) * time.Minute), Value: 0})
		}
		_, err := store.Commit(ctx, []state.Batch{{ID: "zero-drop", Events: events}})
		must(t, err)
		var drops int
		must(t, pool.QueryRow(ctx, "SELECT count(*) FROM jammy.incidents WHERE routing_key='zero-drop' AND kind='drop'").Scan(&drops))
		if drops != 0 {
			t.Fatalf("zero window mean raised %d drop incidents", drops)
		}
	})

	t.Run("TestSortedClaimsAndResultOrder", func(t *testing.T) {
		_, err := pool.Exec(ctx, `CREATE TABLE jammy.claim_order (sequence bigserial, batch_id text);
            CREATE FUNCTION jammy.record_claim_order() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN INSERT INTO jammy.claim_order(batch_id) VALUES (NEW.batch_id); RETURN NEW; END $$;
            CREATE TRIGGER record_claim_order BEFORE INSERT ON jammy.processed_batches
            FOR EACH ROW EXECUTE FUNCTION jammy.record_claim_order()`)
		must(t, err)
		t.Cleanup(func() {
			_, err := pool.Exec(ctx, "DROP TRIGGER record_claim_order ON jammy.processed_batches")
			must(t, err)
		})
		result, err := store.Commit(ctx, []state.Batch{{ID: "sorted-z"}, {ID: "sorted-a"}, {ID: "sorted-z"}})
		must(t, err)
		var claims string
		must(t, pool.QueryRow(ctx, "SELECT string_agg(batch_id, ',' ORDER BY sequence) FROM jammy.claim_order").Scan(&claims))
		if claims != "sorted-a,sorted-z,sorted-z" || result[0] || result[1] || !result[2] {
			t.Fatalf("claim order %s, duplicate results %v", claims, result)
		}
	})

	t.Run("TestRefreshAssetsSuppliesSolarCapacity", func(t *testing.T) {
		_, err := pool.Exec(ctx, "INSERT INTO jammy.assets (asset_id, tenant_id, profile, capacity_kw) VALUES ('solar-test','tenant','solar',100)")
		must(t, err)
		must(t, store.RefreshAssets(ctx))
		_, err = store.Commit(ctx, []state.Batch{{ID: "solar-test", Events: []aggregate.Event{
			{RoutingKey: "solar-test", Profile: "solar", Time: time.Now(), Value: 110.001},
		}}})
		must(t, err)
		var found bool
		must(t, pool.QueryRow(ctx, "SELECT EXISTS (SELECT FROM jammy.incidents WHERE routing_key='solar-test' AND kind='over_capacity')").Scan(&found))
		if !found {
			t.Fatal("background refresh did not supply capacity")
		}
	})

	t.Run("TestAckOnlyAfterCommit", func(t *testing.T) {
		c := setup(t, "rollback", 12)
		_, err := pool.Exec(ctx, `CREATE FUNCTION jammy.interrupt_processor() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$;
			CREATE CONSTRAINT TRIGGER interrupt_processor AFTER INSERT ON jammy.processed_batches
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION jammy.interrupt_processor()`)
		must(t, err)
		_, _, err = Process(ctx, store, []jetstream.Msg{fetch(t, c)}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison message") }, func(int) { t.Fatal("unexpected dead letter") })
		if err == nil {
			t.Fatal("expected transaction to lose its DB connection at commit")
		}
		count(t, "rollback", 0)
		_, err = pool.Exec(ctx, "DROP TRIGGER interrupt_processor ON jammy.processed_batches")
		must(t, err)
		msg := fetch(t, c)
		meta, err := msg.Metadata()
		must(t, err)
		if meta.NumDelivered < 2 {
			t.Fatal("message was not redelivered after failed commit")
		}
		_, _, err = Process(ctx, store, []jetstream.Msg{msg}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison message") }, func(int) { t.Fatal("unexpected dead letter") })
		must(t, err)
		count(t, "rollback", 12)
	})

	t.Run("TestRedeliveryAfterAckwaitNoDoubleCount", func(t *testing.T) {
		c := setup(t, "redelivery", 15)
		first := fetch(t, c)
		time.Sleep(2 * time.Second)
		second := fetch(t, c)
		results, _, err := Process(ctx, store, []jetstream.Msg{first, second}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison message") }, func(int) { t.Fatal("unexpected dead letter") })
		must(t, err)
		if len(results) != 2 || results[0] || !results[1] {
			t.Fatalf("incorrect duplicate result %v", results)
		}
		count(t, "redelivery", 15)
	})

	t.Run("TestKill9RestartExactCounts", func(t *testing.T) {
		c := setup(t, "restart", 20)
		msg := fetch(t, c)
		if err := msg.Nak(); err != nil {
			t.Fatal(err)
		}
		child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCrashHelper$")
		child.Env = append(os.Environ(), "PROCESSOR_CRASH_FIXTURE=1", "PROCESSOR_TEST_DSN="+dsn, "PROCESSOR_TEST_NATS=nats://"+natsAddr)
		var output strings.Builder
		child.Stdout, child.Stderr = &output, &output
		must(t, child.Start())
		finished := make(chan error, 1)
		go func() { finished <- child.Wait(); close(finished) }()
		t.Cleanup(func() { _ = child.Process.Kill(); <-finished })
		for deadline := time.Now().Add(30 * time.Second); ; {
			var committed bool
			must(t, pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM jammy.processed_batches WHERE consumer='processor' AND batch_id='restart')`).Scan(&committed))
			if committed {
				break
			}
			select {
			case err := <-finished:
				t.Fatalf("crash fixture stopped: %v: %s", err, output.String())
			default:
			}
			if time.Now().After(deadline) {
				t.Fatal("subprocess did not commit")
			}
			time.Sleep(50 * time.Millisecond)
		}
		must(t, child.Process.Kill())
		if err := <-finished; err == nil {
			t.Fatal("expected SIGKILL")
		}
		results, _, err := Process(ctx, store, []jetstream.Msg{fetch(t, c)}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison message") }, func(int) { t.Fatal("unexpected dead letter") })
		must(t, err)
		if len(results) != 1 || !results[0] {
			t.Fatalf("expected durable claim after SIGKILL, got %v", results)
		}
		count(t, "restart", 20)
	})

	t.Run("TestTenSecondCommitOutageRecoversWithinFourDeliveries", func(t *testing.T) {
		c := setup(t, "outage", 5)
		flaky := &outageStore{Store: store, until: time.Now().Add(10 * time.Second)}
		for {
			msg := fetch(t, c)
			meta, err := msg.Metadata()
			must(t, err)
			_, _, err = Process(ctx, flaky, []jetstream.Msg{msg}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison message") }, func(int) { t.Fatal("unexpected dead letter") })
			if err == nil {
				if time.Now().Before(flaky.until) || meta.NumDelivered > 4 {
					t.Fatalf("recovered with NumDelivered=%d, want after outage and <= 4", meta.NumDelivered)
				}
				break
			}
			if meta.NumDelivered >= 4 {
				t.Fatalf("delivery %d still failed: %v", meta.NumDelivered, err)
			}
		}
		count(t, "outage", 5)
	})

	t.Run("TestProcessedBatchesPrunedAfter1d", func(t *testing.T) {
		_, err := pool.Exec(ctx, `INSERT INTO jammy.processed_batches (consumer,batch_id,processed_at)
			VALUES ('processor','old',now()-interval '25 hours'),('ingest','old',now()-interval '25 hours'),
			('processor','recent',now()-interval '23 hours')`)
		must(t, err)
		must(t, store.Prepare(ctx))
		var rows int
		must(t, pool.QueryRow(ctx, `SELECT count(*) FROM jammy.processed_batches WHERE batch_id IN ('old','recent')
			AND (consumer,batch_id) <> ('processor','old')`).Scan(&rows))
		var old bool
		must(t, pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM jammy.processed_batches WHERE consumer='processor' AND batch_id='old')`).Scan(&old))
		if rows != 2 || old {
			t.Fatal("claim retention affected wrong rows")
		}
	})
	t.Run("summary_only_skips_raw_partitions", func(t *testing.T) {
		rawHour := "jammy.raw_events_" + time.Now().UTC().Format("2006010215")
		_, err := pool.Exec(ctx, "DROP TABLE IF EXISTS "+rawHour)
		must(t, err)
		var rawBefore int
		must(t, pool.QueryRow(ctx, "SELECT count(*) FROM pg_inherits WHERE inhparent = 'jammy.raw_events'::regclass").Scan(&rawBefore))
		summaryStore := state.New(pool, "processor", 72*time.Hour, .5, nil)
		summaryStore.SummaryOnly = true
		must(t, summaryStore.Prepare(ctx))
		var rawAfter int
		must(t, pool.QueryRow(ctx, "SELECT count(*) FROM pg_inherits WHERE inhparent = 'jammy.raw_events'::regclass").Scan(&rawAfter))
		if rawAfter != rawBefore {
			t.Fatalf("SummaryOnly created raw_events partitions: before=%d after=%d", rawBefore, rawAfter)
		}
		summaryDay := "jammy.summary_1m_" + time.Now().UTC().Add(-72*time.Hour).Format("20060102")
		var exists bool
		must(t, pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", summaryDay).Scan(&exists))
		if !exists {
			t.Fatalf("expected summary partition %s to be created", summaryDay)
		}
	})
}

// outageStore fails every commit until the outage ends.
type outageStore struct {
	*state.Store
	until time.Time
}

func (o *outageStore) Commit(ctx context.Context, batches []state.Batch) ([]bool, error) {
	if time.Now().Before(o.until) {
		return nil, errors.New("simulated failover")
	}
	return o.Store.Commit(ctx, batches)
}

type crashAfterCommit struct{ *state.Store }

func (c crashAfterCommit) Commit(ctx context.Context, batches []state.Batch) ([]bool, error) {
	result, err := c.Store.Commit(ctx, batches)
	if err == nil {
		<-ctx.Done()
	}
	return result, err
}

func TestCrashHelper(t *testing.T) {
	if os.Getenv("PROCESSOR_CRASH_FIXTURE") != "1" {
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	pool, err := pgxpool.New(ctx, os.Getenv("PROCESSOR_TEST_DSN"))
	must(t, err)
	defer pool.Close()
	nc, err := nats.Connect(os.Getenv("PROCESSOR_TEST_NATS"))
	must(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(t, err)
	c, err := js.Consumer(ctx, "restart", "processor")
	must(t, err)
	msg, err := c.Next(jetstream.FetchMaxWait(15 * time.Second))
	must(t, err)
	store := state.New(pool, "processor", 24*time.Hour, .5, nil)
	_, _, err = Process(ctx, crashAfterCommit{store}, []jetstream.Msg{msg}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison message") }, func(int) { t.Fatal("unexpected dead letter") })
	must(t, err)
}

type rawMessage struct {
	jetstream.Msg
	headers    nats.Header
	data       []byte
	meta       *jetstream.MsgMetadata
	acked      bool
	terminated bool
	termReason string
	naked      bool
	nakDelay   time.Duration
}

func (m *rawMessage) Headers() nats.Header               { return m.headers }
func (m *rawMessage) Data() []byte                       { return m.data }
func (m *rawMessage) Ack() error                         { m.acked = true; return nil }
func (m *rawMessage) Term() error                        { m.terminated = true; return nil }
func (m *rawMessage) Nak() error                         { m.naked = true; return nil }
func (m *rawMessage) NakWithDelay(d time.Duration) error { m.naked = true; m.nakDelay = d; return nil }
func (m *rawMessage) TermWithReason(r string) error {
	m.terminated = true
	m.termReason = r
	return nil
}
func (m *rawMessage) Metadata() (*jetstream.MsgMetadata, error) {
	if m.meta == nil {
		return nil, errors.New("no metadata")
	}
	return m.meta, nil
}

type recordingStore struct {
	batches []state.Batch
	err     error
}

func (s *recordingStore) Commit(_ context.Context, batches []state.Batch) ([]bool, error) {
	if s.err != nil {
		return nil, s.err
	}
	s.batches = batches
	return make([]bool, len(batches)), nil
}

func TestProcessUsesIngestValidationAndLastReceiveTime(t *testing.T) {
	store := &recordingStore{}
	messages := make([]jetstream.Msg, 0, 3)
	for i, headerID := range []string{"first", "bad-header", "last"} {
		id := []string{"first", "different", "last"}[i]
		event := &pb.Event{RoutingKey: "already-at-ingest", Profile: "synth-small"}
		body, err := proto.Marshal(&pb.EventBatch{BatchId: id, Events: []*pb.Event{event}})
		must(t, err)
		headers := nats.Header{}
		headers.Set("Content-Type", "application/x-protobuf")
		headers.Set("Nats-Msg-Id", headerID)
		headers.Set("Jammy-Received-At-Ms", strconv.Itoa(100+i))
		messages = append(messages, &rawMessage{headers: headers, data: body})
	}
	poison := 0
	results, received, err := Process(t.Context(), store, messages, 10, 64<<20, time.Minute, func() { poison++ }, func(int) { t.Fatal("unexpected dead letter") })
	if err != nil || poison != 1 || len(results) != 2 || len(store.batches) != 2 || received.UnixMilli() != 102 {
		t.Fatalf("results %v, batches %v, received %s, poison %d, error %v", results, store.batches, received, poison, err)
	}
	for i, message := range messages {
		raw := message.(*rawMessage)
		if raw.acked != (i != 1) || raw.terminated != (i == 1) {
			t.Fatalf("wrong disposition for message %d: acked=%v terminated=%v", i, raw.acked, raw.terminated)
		}
	}
}

func TestProcessTerminatesUndecodableBatch(t *testing.T) {
	msg := &rawMessage{headers: nats.Header{"Content-Type": {"application/x-protobuf"}}, data: []byte{0xff}}
	store := &recordingStore{}
	poison := 0
	results, _, err := Process(t.Context(), store, []jetstream.Msg{msg}, 10, 64<<20, time.Minute, func() { poison++ }, func(int) { t.Fatal("unexpected dead letter") })
	must(t, err)
	if poison != 1 || !msg.terminated || msg.acked || len(results) != 0 || len(store.batches) != 0 {
		t.Fatalf("poison=%d terminated=%v acked=%v results=%v stored=%v", poison, msg.terminated, msg.acked, results, store.batches)
	}
}

func TestProcessTerminatesBatchIdMismatchWithoutDB(t *testing.T) {
	body, err := proto.Marshal(&pb.EventBatch{BatchId: "expected", Events: []*pb.Event{{Profile: "synth-small", RoutingKey: "a"}}})
	must(t, err)
	msg := &rawMessage{
		headers: nats.Header{"Content-Type": {"application/x-protobuf"}, "Nats-Msg-Id": {"different"}, "Jammy-Received-At-Ms": {"100"}},
		data:    body,
	}
	store := &recordingStore{err: errors.New("should not touch DB")}
	poison := 0
	results, _, err := Process(t.Context(), store, []jetstream.Msg{msg}, 10, 64<<20, time.Minute, func() { poison++ }, func(int) { t.Fatal("unexpected dead letter") })
	must(t, err)
	if poison != 1 || !msg.terminated || msg.acked || msg.naked || len(results) != 0 {
		t.Fatalf("poison=%d terminated=%v acked=%v naked=%v results=%v", poison, msg.terminated, msg.acked, msg.naked, results)
	}
}

func commitFailureMessage(t *testing.T, numDelivered uint64) *rawMessage {
	t.Helper()
	body, err := proto.Marshal(&pb.EventBatch{BatchId: "b1", Events: []*pb.Event{{Profile: "synth-small", RoutingKey: "a"}}})
	must(t, err)
	return &rawMessage{
		headers: nats.Header{"Content-Type": {"application/x-protobuf"}, "Nats-Msg-Id": {"b1"}, "Jammy-Received-At-Ms": {"100"}},
		data:    body,
		meta:    &jetstream.MsgMetadata{NumDelivered: numDelivered, Stream: "raw-a1", Sequence: jetstream.SequencePair{Stream: 7}},
	}
}

func TestNakDelaySchedule(t *testing.T) {
	want := []time.Duration{2, 4, 8, 16, 32, 60, 60, 60, 60, 60, 60, 60}
	var total time.Duration
	for i, seconds := range want {
		n := uint64(i + 1)
		base := seconds * time.Second
		if got := nakBackoff(n); got != base {
			t.Fatalf("nakBackoff(%d) = %v, want %v", n, got, base)
		}
		for range 100 {
			if d := nakDelay(n); d < base*8/10 || d > base*12/10 {
				t.Fatalf("nakDelay(%d) = %v, outside +/-20%% of %v", n, d, base)
			}
		}
		if n <= 9 {
			total += base
		}
	}
	if total < 240*time.Second {
		t.Fatalf("backoff over 9 deliveries = %v, want >= 240s", total)
	}
	if nakBackoff(0) != 2*time.Second || nakBackoff(1<<63) != time.Minute {
		t.Fatal("nakBackoff edge values")
	}
}

func TestProcessNaksWithBackoffOnTransientCommitError(t *testing.T) {
	msg := commitFailureMessage(t, 3)
	store := &recordingStore{err: errors.New("db unavailable")}
	_, _, err := Process(t.Context(), store, []jetstream.Msg{msg}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison") }, func(int) { t.Fatal("unexpected dead letter") })
	if FailedCount(err) != 1 || !CommitFailed(err) || !msg.naked || msg.terminated || msg.acked {
		t.Fatalf("err=%v failed=%d naked=%v term=%v ack=%v", err, FailedCount(err), msg.naked, msg.terminated, msg.acked)
	}
	if msg.nakDelay < 6400*time.Millisecond || msg.nakDelay > 9600*time.Millisecond {
		t.Fatalf("nak delay = %v, want 8s +/-20%%", msg.nakDelay)
	}
}

func TestProcessNaksWithFirstDelayWithoutMetadata(t *testing.T) {
	msg := commitFailureMessage(t, 0)
	msg.meta = nil
	store := &recordingStore{err: errors.New("db unavailable")}
	_, _, err := Process(t.Context(), store, []jetstream.Msg{msg}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison") }, func(int) { t.Fatal("unexpected dead letter") })
	if !CommitFailed(err) || !msg.naked || msg.nakDelay < 1600*time.Millisecond || msg.nakDelay > 2400*time.Millisecond {
		t.Fatalf("err=%v naked=%v delay=%v", err, msg.naked, msg.nakDelay)
	}
}

func TestProcessTerminatesOnLastDelivery(t *testing.T) {
	msg := commitFailureMessage(t, 10)
	store := &recordingStore{err: errors.New("db unavailable")}
	dead := 0
	_, _, err := Process(t.Context(), store, []jetstream.Msg{msg}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison") }, func(n int) { dead += n })
	if !CommitFailed(err) || FailedCount(err) != 0 || dead != 1 || !msg.terminated || msg.termReason != "max_deliver" || msg.naked || msg.acked {
		t.Fatalf("err=%v failed=%d dead=%d term=%v reason=%q naked=%v ack=%v",
			err, FailedCount(err), dead, msg.terminated, msg.termReason, msg.naked, msg.acked)
	}
}

func TestProcessNaksFencedCommitOnLastDelivery(t *testing.T) {
	msg := commitFailureMessage(t, 10)
	store := &recordingStore{err: fmt.Errorf("commit: %w", leasefence.ErrFenced)}
	_, _, err := Process(t.Context(), store, []jetstream.Msg{msg}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison") }, func(int) { t.Fatal("unexpected dead letter") })
	if !CommitFailed(err) || FailedCount(err) != 1 || msg.terminated || !msg.naked || msg.acked {
		t.Fatalf("err=%v failed=%d term=%v naked=%v ack=%v", err, FailedCount(err), msg.terminated, msg.naked, msg.acked)
	}
}

func TestPoisonTermFailureIsNotCommitFailure(t *testing.T) {
	err := processError{failed: 1, cause: errors.New("term failed")}
	if CommitFailed(err) || FailedCount(err) != 1 {
		t.Fatal("poison term failure reported as commit failure")
	}
}

type selectiveStore struct {
	failedID string
	calls    [][]string
}

func (s *selectiveStore) Commit(_ context.Context, batches []state.Batch) ([]bool, error) {
	ids := make([]string, len(batches))
	fail := false
	for i, batch := range batches {
		ids[i] = batch.ID
		fail = fail || batch.ID == s.failedID
	}
	s.calls = append(s.calls, ids)
	if fail {
		return nil, errors.New("batch constraint violation")
	}
	return make([]bool, len(batches)), nil
}

func TestProcessRetriesOnlyFailingBatchToMaxDeliver(t *testing.T) {
	for _, delivered := range []uint64{9, 10} {
		bad := commitFailureMessage(t, delivered)
		good := commitFailureMessage(t, 10)
		body, err := proto.Marshal(&pb.EventBatch{BatchId: "good", Events: []*pb.Event{{Profile: "synth-small", RoutingKey: "a"}}})
		must(t, err)
		good.data = body
		good.headers.Set("Nats-Msg-Id", "good")
		good.headers.Set("Jammy-Received-At-Ms", "101")
		store := &selectiveStore{failedID: "b1"}
		dead := 0
		results, received, err := Process(t.Context(), store, []jetstream.Msg{bad, good}, 10, 64<<20, time.Minute, func() { t.Fatal("unexpected poison") }, func(n int) { dead += n })
		atLimit := delivered == 10
		wantDead := 0
		if atLimit {
			wantDead = 1
		}
		if !CommitFailed(err) || FailedCount(err) != 1-wantDead || dead != wantDead || len(results) != 1 ||
			received.UnixMilli() != 101 || !good.acked || good.terminated || bad.acked ||
			bad.terminated != atLimit || bad.naked == atLimit || len(store.calls) != 3 {
			t.Fatalf("delivery %d: results=%v received=%v err=%v dead=%d good=%+v bad=%+v commits=%v",
				delivered, results, received, err, dead, good, bad, store.calls)
		}
	}
}

// stalledStore models a database that never answers: every commit waits for its context.
type stalledStore struct {
	calls int
	first time.Duration
}

func (s *stalledStore) Commit(ctx context.Context, _ []state.Batch) ([]bool, error) {
	s.calls++
	wait := 50 * time.Millisecond
	if s.calls == 1 {
		wait = s.first
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(wait):
		return nil, context.DeadlineExceeded
	}
}

func TestProcessBoundsRetriesOnStalledStore(t *testing.T) {
	// first: the whole-fetch commit ends inside or after the retry budget.
	for _, first := range []time.Duration{time.Millisecond, 150 * time.Millisecond} {
		messages := make([]jetstream.Msg, 256)
		for i := range messages {
			messages[i] = commitFailureMessage(t, 10)
		}
		store := &stalledStore{first: first}
		start := time.Now()
		_, _, err := Process(t.Context(), store, messages, 10, 64<<20, 120*time.Millisecond,
			func() { t.Fatal("unexpected poison") }, func(n int) {
				// Only a batch that failed on its own may be dead-lettered.
				if n > 3 {
					t.Fatalf("dead-lettered %d batches", n)
				}
			})
		if elapsed := time.Since(start); !CommitFailed(err) || elapsed > time.Second || store.calls > 4 {
			t.Fatalf("first=%v: elapsed=%v commits=%d err=%v", first, elapsed, store.calls, err)
		}
		for i, message := range messages[3:] {
			if m := message.(*rawMessage); !m.naked || m.terminated || m.acked {
				t.Fatalf("first=%v: message %d: %+v", first, i+3, m)
			}
		}
	}
}

func TestProcessLogsPoisonTermination(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	headers := nats.Header{"Content-Type": {"application/x-protobuf"}, "Nats-Msg-Id": {"batch-bad"}}
	meta := &jetstream.MsgMetadata{Stream: "raw-a1"}
	meta.Sequence.Stream = 42
	msg := &rawMessage{headers: headers, data: []byte{0xff}, meta: meta}
	poison := 0
	_, _, err := Process(t.Context(), &recordingStore{}, []jetstream.Msg{msg}, 10, 64<<20, time.Minute, func() { poison++ }, func(int) {})
	if err != nil || poison != 1 || !msg.terminated {
		t.Fatalf("err %v, poison %d, terminated %v", err, poison, msg.terminated)
	}
	var entries []map[string]any
	for line := range strings.Lines(logs.String()) {
		var entry map[string]any
		must(t, json.Unmarshal([]byte(line), &entry))
		entries = append(entries, entry)
	}
	if len(entries) != 1 {
		t.Fatalf("got %d log lines, want 1: %s", len(entries), logs.String())
	}
	entry := entries[0]
	if entry["level"] != "WARN" || entry["msg"] != "Processor poison message terminated" ||
		entry["stream"] != "raw-a1" || entry["stream_seq"] != float64(42) || entry["batch_id"] != "batch-bad" || entry["error"] == nil {
		t.Fatalf("poison log = %v", entry)
	}
}

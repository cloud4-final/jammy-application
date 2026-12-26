package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
)

func TestFencedProcessorWaitsToPullAndRecovers(t *testing.T) {
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	docker := func(args ...string) string {
		t.Helper()
		// Image pull progress goes to stderr; stdout carries only the ID or port.
		var stderr strings.Builder
		cmd := exec.Command("docker", args...)
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("docker %v: %v: %s", args, err, stderr.String())
		}
		return strings.TrimSpace(string(out))
	}
	launch := func(port string, options ...string) string {
		t.Helper()
		id := docker(append([]string{"run", "-d", "-p", "127.0.0.1::" + port}, options...)...)
		t.Cleanup(func() { docker("rm", "-f", id) })
		return docker("port", id, port+"/tcp")
	}
	wait := func(description string, condition func() bool) {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
			if condition() {
				return
			}
		}
		t.Fatalf("timed out waiting for %s", description)
	}
	pg := launch("5432", "-e", "POSTGRES_PASSWORD=test", "postgres:17.12-trixie")
	dsn := "postgres://postgres:test@" + pg + "/postgres?sslmode=disable"
	pool, err := pgxpool.New(ctx, dsn)
	must(err)
	defer pool.Close()
	wait("PostgreSQL", func() bool { return pool.Ping(ctx) == nil })
	for _, name := range []string{"0001_init", "0003_site_lease_state", "0009_energy_profiles", "0011_processed_batch_source_evidence"} {
		body, err := os.ReadFile("../../contracts/db/migrations/" + name + ".up.sql")
		must(err)
		_, err = pool.Exec(ctx, string(body))
		must(err)
	}
	url := "nats://" + launch("4222", "nats:2.15.3", "-js")
	var nc *nats.Conn
	wait("NATS", func() bool {
		nc, err = nats.Connect(url)
		return err == nil
	})
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(err)
	const stream, subject = "raw-fixture", "jammy.raw.raw-fixture"
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: stream, Subjects: []string{subject}})
	must(err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	port := listener.Addr().(*net.TCPAddr).Port
	must(listener.Close())
	for key, value := range map[string]string{
		"PIPELINE_MODE": "jetstream", "SITE_ID": "fixture", "WRITE_FENCE": "true",
		"DATABASE_URL": dsn, "NATS_URL": url, "NATS_STREAMS": stream,
		"CONSUMER_NAME": "processor", "ADMIN_PORT": strconv.Itoa(port), "ACK_WAIT_SECONDS": "1",
		"PROCESSOR_MAX_DELIVER": "2",
	} {
		t.Setenv(key, value)
	}
	cfg, err := load()
	must(err)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- cfg.run(runCtx) }()
	defer func() {
		cancel()
		must(<-done)
	}()
	client := http.Client{Timeout: time.Second}
	ready := func() bool {
		resp, err := client.Get("http://" + listener.Addr().String() + "/readyz")
		if err != nil {
			return false
		}
		defer func() { must(resp.Body.Close()) }()
		return resp.StatusCode == http.StatusOK
	}
	wait("readiness while fenced", ready)
	consumer, err := js.Consumer(ctx, stream, "processor")
	must(err)
	for i := range 3 {
		id := strconv.Itoa(i)
		now := time.Now().UnixMilli()
		msg := nats.NewMsg(subject)
		msg.Data, err = proto.Marshal(&pb.EventBatch{BatchId: id, Events: []*pb.Event{{
			EventId: id, RoutingKey: "asset", Profile: "synth-small", SchemaVersion: 1, EventTimeUnixMs: now,
		}}})
		must(err)
		msg.Header.Set("Nats-Msg-Id", id)
		msg.Header.Set("Content-Type", "application/x-protobuf")
		msg.Header.Set("Jammy-Received-At-Ms", strconv.FormatInt(now, 10))
		_, err = js.PublishMsg(ctx, msg)
		must(err)
	}
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		info, err := consumer.Info(ctx)
		must(err)
		if info.Delivered.Consumer != 0 || !ready() {
			t.Fatalf("processor delivered %d messages or became unready while fenced", info.Delivered.Consumer)
		}
	}
	_, err = pool.Exec(ctx, `INSERT INTO jammy.site_lease_state (site_id, holder, epoch, fenced, renewed_at)
		VALUES ('fixture', true, 1, false, clock_timestamp())`)
	must(err)
	wait("all deliveries to be acknowledged", func() bool {
		info, err := consumer.Info(ctx)
		must(err)
		return info.AckFloor.Stream == 3
	})
	var count int
	must(pool.QueryRow(ctx, "SELECT COALESCE(sum(count), 0) FROM jammy.summary_1m").Scan(&count))
	if count != 3 {
		t.Fatalf("summary count = %d, want 3", count)
	}
}

// TestResendAfterDedupWindowStoresOnce: a client resends a batch after the
// JetStream duplicate window, so the stream holds two copies with the same
// Nats-Msg-Id. The processor's batch claim in jammy.processed_batches counts
// the batch once. The window here is 1 s instead of ingest's 2 min; the claim
// does not depend on the window length.
func TestResendAfterDedupWindowStoresOnce(t *testing.T) {
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	docker := func(args ...string) string {
		t.Helper()
		// Image pull progress goes to stderr; stdout carries only the ID or port.
		var stderr strings.Builder
		cmd := exec.Command("docker", args...)
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("docker %v: %v: %s", args, err, stderr.String())
		}
		return strings.TrimSpace(string(out))
	}
	launch := func(port string, options ...string) string {
		t.Helper()
		id := docker(append([]string{"run", "-d", "-p", "127.0.0.1::" + port}, options...)...)
		t.Cleanup(func() { docker("rm", "-f", id) })
		return docker("port", id, port+"/tcp")
	}
	wait := func(description string, condition func() bool) {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
			if condition() {
				return
			}
		}
		t.Fatalf("timed out waiting for %s", description)
	}
	pg := launch("5432", "-e", "POSTGRES_PASSWORD=test", "postgres:17.12-trixie")
	dsn := "postgres://postgres:test@" + pg + "/postgres?sslmode=disable"
	pool, err := pgxpool.New(ctx, dsn)
	must(err)
	defer pool.Close()
	wait("PostgreSQL", func() bool { return pool.Ping(ctx) == nil })
	for _, name := range []string{"0001_init", "0003_site_lease_state", "0009_energy_profiles", "0011_processed_batch_source_evidence"} {
		body, err := os.ReadFile("../../contracts/db/migrations/" + name + ".up.sql")
		must(err)
		_, err = pool.Exec(ctx, string(body))
		must(err)
	}
	url := "nats://" + launch("4222", "nats:2.15.3", "-js")
	var nc *nats.Conn
	wait("NATS", func() bool {
		nc, err = nats.Connect(url)
		return err == nil
	})
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(err)
	const stream, subject, batchID = "raw-resend", "jammy.raw.raw-resend", "resend-1"
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: stream, Subjects: []string{subject}, Duplicates: time.Second})
	must(err)
	data, err := proto.Marshal(&pb.EventBatch{BatchId: batchID, Events: []*pb.Event{{
		EventId: "resend-event-1", RoutingKey: "resend-asset", Profile: "synth-small", SchemaVersion: 1, EventTimeUnixMs: time.Now().UnixMilli(),
	}}})
	must(err)
	// publish sends the batch as ingest does and reports whether JetStream
	// answered it as a duplicate.
	publish := func() bool {
		t.Helper()
		msg := nats.NewMsg(subject)
		msg.Data = data
		msg.Header.Set("Nats-Msg-Id", batchID)
		msg.Header.Set("Content-Type", "application/x-protobuf")
		msg.Header.Set("Jammy-Received-At-Ms", strconv.FormatInt(time.Now().UnixMilli(), 10))
		ack, err := js.PublishMsg(ctx, msg)
		must(err)
		return ack.Duplicate
	}
	if publish() {
		t.Fatal("first publish was reported as a duplicate")
	}
	wait("a resend after the duplicate window to be stored", func() bool { return !publish() })
	s, err := js.Stream(ctx, stream)
	must(err)
	info, err := s.Info(ctx)
	must(err)
	if info.State.Msgs != 2 {
		t.Fatalf("stream holds %d messages, want 2 copies of the batch", info.State.Msgs)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	port := listener.Addr().(*net.TCPAddr).Port
	must(listener.Close())
	for key, value := range map[string]string{
		"PIPELINE_MODE": "jetstream", "SITE_ID": "fixture", "WRITE_FENCE": "false",
		"DATABASE_URL": dsn, "NATS_URL": url, "NATS_STREAMS": stream,
		"CONSUMER_NAME": "processor", "ADMIN_PORT": strconv.Itoa(port), "ACK_WAIT_SECONDS": "5",
	} {
		t.Setenv(key, value)
	}
	cfg, err := load()
	must(err)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- cfg.run(runCtx) }()
	defer func() {
		cancel()
		must(<-done)
	}()
	wait("both copies to be acknowledged", func() bool {
		consumer, err := js.Consumer(ctx, stream, "processor")
		if err != nil {
			return false
		}
		info, err := consumer.Info(ctx)
		return err == nil && info.AckFloor.Stream == 2
	})
	var count, claims int
	must(pool.QueryRow(ctx, "SELECT COALESCE(sum(count), 0) FROM jammy.summary_1m WHERE routing_key = 'resend-asset'").Scan(&count))
	must(pool.QueryRow(ctx, "SELECT count(*) FROM jammy.processed_batches WHERE consumer = 'processor' AND batch_id = $1", batchID).Scan(&claims))
	if count != 1 || claims != 1 {
		t.Fatalf("summary count = %d, claims = %d, want 1 and 1: the resent batch was counted twice", count, claims)
	}
}

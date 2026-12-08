package sinkjs

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/metric/noop"
)

func startIsolatedJetStream(t *testing.T) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	binary := os.Getenv("NATS_SERVER_BIN")
	if binary == "" {
		t.Skip("set NATS_SERVER_BIN to run with a standalone loopback server")
	}
	dir := t.TempDir()
	logFile, err := os.Create(filepath.Join(dir, "server.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = logFile.Close() })
	cmd := exec.CommandContext(t.Context(), binary, "-js", "-a", "127.0.0.1", "-p", "-1",
		"-sd", filepath.Join(dir, "store"), "--ports_file_dir", dir)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			logs, _ := os.ReadFile(logFile.Name())
			t.Logf("NATS server log:\n%s", logs)
		}
	})
	portFile := filepath.Join(dir, fmt.Sprintf("%s_%d.ports", filepath.Base(binary), cmd.Process.Pid))
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var ports struct{ Nats []string }
		if data, err := os.ReadFile(portFile); err == nil && json.Unmarshal(data, &ports) == nil && len(ports.Nats) == 1 {
			nc, err := nats.Connect(ports.Nats[0], nats.Timeout(time.Second))
			if err == nil {
				t.Cleanup(nc.Close)
				js, err := jetstream.New(nc)
				if err != nil {
					t.Fatal(err)
				}
				return nc, js
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("isolated NATS server did not become available")
	return nil, nil
}

func TestInterestRawRequiresOwnerProvisioning(t *testing.T) {
	nc, js := startIsolatedJetStream(t)
	ctx := t.Context()
	sink, err := New(js, nc.IsConnected, "raw-a1", 6*time.Hour, 6<<30, time.Hour, 1<<20,
		1, 1, jetstream.InterestPolicy, jetstream.DiscardOld, 3*time.Second, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg := sink.raw; cfg.Retention != jetstream.InterestPolicy || cfg.Discard != jetstream.DiscardOld {
		t.Fatalf("unexpected raw policy: %+v", cfg)
	}
	if err := sink.Prepare(ctx); err == nil || !strings.Contains(err.Error(), "provision") {
		t.Fatalf("Prepare with missing Interest stream = %v, want provisioning error", err)
	}
	if _, err := js.Stream(ctx, sink.raw.Name); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatalf("ingest created Interest stream or lookup failed: %v", err)
	}

	// Rollout can encounter a legacy Limits stream before the owner changes it.
	legacy := sink.raw
	legacy.Retention, legacy.Discard, legacy.MaxBytes = jetstream.LimitsPolicy, jetstream.DiscardNew, 5<<30
	stream, err := js.CreateStream(ctx, legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Prepare(ctx); err != nil {
		t.Fatalf("legacy Limits stream should remain usable: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cfg := info.Config; cfg.Retention != jetstream.LimitsPolicy || cfg.Discard != jetstream.DiscardNew || cfg.MaxBytes != 5<<30 {
		t.Fatalf("legacy stream was modified: %+v", cfg)
	}
	quarantine, err := js.Stream(ctx, sink.rejected.Name)
	if err != nil {
		t.Fatal(err)
	}
	if cfg := quarantine.CachedInfo().Config; cfg.Retention != jetstream.LimitsPolicy || cfg.Discard != jetstream.DiscardNew {
		t.Fatalf("quarantine policy changed: %+v", cfg)
	}

	if _, err := js.UpdateStream(ctx, sink.raw); err != nil {
		t.Fatal(err)
	}
	if err := sink.Prepare(ctx); err == nil || !strings.Contains(err.Error(), "archiver") {
		t.Fatalf("Prepare with no durables = %v, want archiver diagnostic", err)
	}
	subject := sink.raw.Subjects[0]
	add := func(name string, ack jetstream.AckPolicy) jetstream.Consumer {
		t.Helper()
		consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
			Durable: name, FilterSubject: subject, AckPolicy: ack,
		})
		if err != nil {
			t.Fatal(err)
		}
		return consumer
	}
	archiver := add("archiver", jetstream.AckExplicitPolicy)
	if err := sink.Prepare(ctx); err == nil || !strings.Contains(err.Error(), "processor") {
		t.Fatalf("Prepare with archiver only = %v, want processor diagnostic", err)
	}
	add("processor", jetstream.AckAllPolicy)
	if err := sink.Prepare(ctx); err == nil || !strings.Contains(err.Error(), "explicit ACK") {
		t.Fatalf("Prepare with incompatible processor = %v, want ACK diagnostic", err)
	}
	if err := stream.DeleteConsumer(ctx, "processor"); err != nil {
		t.Fatal(err)
	}
	processor := add("processor", jetstream.AckExplicitPolicy)
	if err := sink.Prepare(ctx); err != nil || !sink.Check(ctx) {
		t.Fatalf("Interest stream with both durables should be ready: %v", err)
	}
	if _, err := js.Publish(ctx, subject, []byte("batch")); err != nil {
		t.Fatal(err)
	}
	for _, consumer := range []jetstream.Consumer{archiver, processor} {
		msg, err := consumer.Next(jetstream.FetchMaxWait(time.Second))
		if err != nil || string(msg.Data()) != "batch" {
			t.Fatalf("durable did not receive the batch: %v", err)
		}
		if err := msg.DoubleAck(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := stream.DeleteConsumer(ctx, "processor"); err != nil {
		t.Fatal(err)
	}
	if sink.Check(ctx) {
		t.Fatal("Interest stream remained healthy after processor durable was removed")
	}
}

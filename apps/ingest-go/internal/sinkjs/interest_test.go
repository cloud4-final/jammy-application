package sinkjs

import (
	"context"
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
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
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

type fakeInterestJS struct {
	jetstream.JetStream
	streamErr error
	stream    jetstream.Stream
	quarErr   error
}

func (f *fakeInterestJS) Stream(_ context.Context, name string) (jetstream.Stream, error) {
	if strings.HasPrefix(name, "quarantine-") {
		if f.quarErr != nil {
			return nil, f.quarErr
		}
		return &fakeInterestStream{name: name, retention: jetstream.LimitsPolicy, subject: "jammy.quarantine.raw-a1"}, nil
	}
	if f.streamErr != nil {
		return nil, f.streamErr
	}
	return f.stream, nil
}

func (f *fakeInterestJS) CreateStream(_ context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	if f.quarErr != nil {
		return nil, f.quarErr
	}
	return &fakeInterestStream{name: cfg.Name, retention: cfg.Retention, subject: cfg.Subjects[0]}, nil
}

type fakeInterestStream struct {
	jetstream.Stream
	name      string
	retention jetstream.RetentionPolicy
	subject   string
	consumers map[string]fakeConsumerResult
}

type fakeConsumerResult struct {
	cfg jetstream.ConsumerConfig
	err error
}

func (f *fakeInterestStream) CachedInfo() *jetstream.StreamInfo {
	return &jetstream.StreamInfo{
		Config: jetstream.StreamConfig{
			Name:      f.name,
			Subjects:  []string{f.subject},
			Retention: f.retention,
			Discard:   jetstream.DiscardOld,
			MaxAge:    6 * time.Hour,
			MaxBytes:  6 << 30,
			Replicas:  3,
		},
	}
}

func (f *fakeInterestStream) Consumer(_ context.Context, name string) (jetstream.Consumer, error) {
	res, ok := f.consumers[name]
	if !ok {
		return nil, jetstream.ErrConsumerNotFound
	}
	if res.err != nil {
		return nil, res.err
	}
	return &fakeInterestConsumer{cfg: res.cfg}, nil
}

type fakeInterestConsumer struct {
	jetstream.Consumer
	cfg jetstream.ConsumerConfig
}

func (f *fakeInterestConsumer) CachedInfo() *jetstream.ConsumerInfo {
	return &jetstream.ConsumerInfo{Config: f.cfg}
}

func interestCheckErrorsByReason(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "jammy_ingest_interest_check_errors" {
				continue
			}
			for _, pt := range m.Data.(metricdata.Sum[int64]).DataPoints {
				reason, _ := pt.Attributes.Value("reason")
				counts[reason.AsString()] += pt.Value
			}
		}
	}
	return counts
}

func TestInterestCheckTransientAndPermissionErrors(t *testing.T) {
	ctx := t.Context()
	subject := "jammy.raw.raw-a1"
	validArchiver := fakeConsumerResult{cfg: jetstream.ConsumerConfig{
		Durable: "archiver", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: subject,
	}}
	validProcessor := fakeConsumerResult{cfg: jetstream.ConsumerConfig{
		Durable: "processor", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: subject,
	}}

	stream := &fakeInterestStream{
		name:      "raw-a1",
		retention: jetstream.InterestPolicy,
		subject:   subject,
		consumers: map[string]fakeConsumerResult{
			"archiver":  validArchiver,
			"processor": validProcessor,
		},
	}
	js := &fakeInterestJS{
		stream:  stream,
		quarErr: jetstream.ErrStreamNotFound,
	}

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	connected := true
	sink, err := New(js, func() bool { return connected }, "raw-a1", 6*time.Hour, 6<<30, time.Hour, 1<<20,
		3, 3, jetstream.InterestPolicy, jetstream.DiscardOld, 3*time.Second, provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}

	// Startup gating stays strict before a good state is established.
	stream.consumers["processor"] = fakeConsumerResult{err: context.DeadlineExceeded}
	if err := sink.Prepare(ctx); err == nil {
		t.Fatal("Prepare succeeded on consumer timeout, want error")
	}
	if sink.Check(ctx) {
		t.Fatal("Check returned true before any good state was established")
	}
	stream.consumers["processor"] = fakeConsumerResult{err: nats.ErrAuthorization}
	if err := sink.Prepare(ctx); err == nil {
		t.Fatal("Prepare succeeded on consumer auth error, want error")
	}

	// Establish a healthy baseline via Prepare and Check.
	stream.consumers["processor"] = validProcessor
	if err := sink.Prepare(ctx); err != nil {
		t.Fatalf("Prepare with valid durables failed: %v", err)
	}
	if !sink.Check(ctx) {
		t.Fatal("Check returned false with valid Interest stream and durables")
	}

	// Transient and permission errors keep the last good state (true).
	keepAliveCases := []struct {
		name       string
		streamErr  error
		archErr    error
		procErr    error
		wantReason string
	}{
		{name: "consumer context deadline", procErr: context.DeadlineExceeded, wantReason: "timeout"},
		{name: "consumer nats timeout", procErr: nats.ErrTimeout, wantReason: "timeout"},
		{name: "consumer no stream response", procErr: jetstream.ErrNoStreamResponse, wantReason: "no_responders"},
		{name: "consumer no responders", archErr: nats.ErrNoResponders, wantReason: "no_responders"},
		{name: "consumer reconnecting", procErr: nats.ErrConnectionReconnecting, wantReason: "disconnected"},
		{name: "consumer authorization err", procErr: nats.ErrAuthorization, wantReason: "auth"},
		{name: "consumer permission violation", archErr: nats.ErrPermissionViolation, wantReason: "auth"},
		{name: "consumer api 403", procErr: &jetstream.APIError{Code: 403, Description: "permissions violation"}, wantReason: "auth"},
		{name: "stream lookup timeout", streamErr: context.DeadlineExceeded, wantReason: "timeout"},
	}

	prevCounts := interestCheckErrorsByReason(t, reader)
	for _, tc := range keepAliveCases {
		t.Run(tc.name, func(t *testing.T) {
			js.streamErr = tc.streamErr
			if tc.archErr != nil {
				stream.consumers["archiver"] = fakeConsumerResult{err: tc.archErr}
			} else {
				stream.consumers["archiver"] = validArchiver
			}
			if tc.procErr != nil {
				stream.consumers["processor"] = fakeConsumerResult{err: tc.procErr}
			} else {
				stream.consumers["processor"] = validProcessor
			}
			if !sink.Check(ctx) {
				t.Fatalf("Check failed on non-definitive error (%s), want last good state preserved", tc.name)
			}
			now := interestCheckErrorsByReason(t, reader)
			if now[tc.wantReason] != prevCounts[tc.wantReason]+1 {
				t.Fatalf("reason=%q count = %d, want %d", tc.wantReason, now[tc.wantReason], prevCounts[tc.wantReason]+1)
			}
			prevCounts = now
		})
	}

	// Reset to healthy, then verify definitive failures flip readiness to false.
	js.streamErr = nil
	stream.consumers["archiver"] = validArchiver
	stream.consumers["processor"] = validProcessor
	if !sink.Check(ctx) {
		t.Fatal("Check did not recover after transient errors cleared")
	}

	// Transient error on archiver must not mask a definitive deletion on processor.
	stream.consumers["archiver"] = fakeConsumerResult{err: context.DeadlineExceeded}
	stream.consumers["processor"] = fakeConsumerResult{err: jetstream.ErrConsumerNotFound}
	if sink.Check(ctx) {
		t.Fatal("Check stayed true when processor durable was missing")
	}
	// A subsequent transient error keeps the now-unhealthy state (false).
	stream.consumers["processor"] = fakeConsumerResult{err: context.DeadlineExceeded}
	if sink.Check(ctx) {
		t.Fatal("Check flipped back to true on transient error after definitive failure")
	}

	// Recover, then test incompatible durable and missing stream.
	stream.consumers["archiver"] = validArchiver
	stream.consumers["processor"] = validProcessor
	if !sink.Check(ctx) {
		t.Fatal("Check did not recover after durables restored")
	}
	stream.consumers["processor"] = fakeConsumerResult{cfg: jetstream.ConsumerConfig{
		Durable: "processor", AckPolicy: jetstream.AckAllPolicy, FilterSubject: subject,
	}}
	if sink.Check(ctx) {
		t.Fatal("Check stayed true with incompatible durable AckAllPolicy")
	}

	stream.consumers["processor"] = validProcessor
	if !sink.Check(ctx) {
		t.Fatal("Check did not recover after processor durable fixed")
	}
	js.streamErr = jetstream.ErrStreamNotFound
	if sink.Check(ctx) {
		t.Fatal("Check stayed true when stream was not found")
	}
}

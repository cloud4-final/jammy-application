package sinkjs

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/ingest-go/internal/server"
	"github.com/cloud4-final/jammy-application/libs/go/gate"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/klauspost/compress/zstd"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"
)

func TestStreamConfigReplicas(t *testing.T) {
	if got := streamConfig("raw-a1", "jammy.raw.raw-a1", time.Hour, 1<<20, 3).Replicas; got != 3 {
		t.Fatalf("Replicas = %d, want 3", got)
	}
	sink, err := New(nil, nil, "raw-a1", time.Hour, 1<<20, time.Hour, 1<<20, 3, 2,
		jetstream.LimitsPolicy, jetstream.DiscardNew, 3*time.Second, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	if sink.raw.Replicas != 3 || sink.rejected.Replicas != 2 {
		t.Fatalf("raw replicas %d, quarantine replicas %d, want 3 and 2", sink.raw.Replicas, sink.rejected.Replicas)
	}
}

// capturingJS records raw-stream publishes without a NATS server.
type capturingJS struct {
	jetstream.JetStream
	mu   sync.Mutex
	msgs map[string]*nats.Msg
}

func (c *capturingJS) PublishMsg(_ context.Context, msg *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.msgs[msg.Header.Get("Nats-Msg-Id")] = msg
	return &jetstream.PubAck{}, nil
}

func TestConcurrentJSONStoreSharesEncoder(t *testing.T) {
	js := &capturingJS{msgs: map[string]*nats.Msg{}}
	sink, err := New(js, nil, "raw-a1", time.Hour, 1<<20, time.Hour, 1<<20, 1, 1,
		jetstream.LimitsPolicy, jetstream.DiscardNew, 3*time.Second, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	const workers = 16
	want := make([]*pb.EventBatch, workers)
	for i := range want {
		want[i] = &pb.EventBatch{
			BatchId: fmt.Sprintf("batch-%d", i), ProducerId: "test",
			Events: []*pb.Event{{EventId: fmt.Sprintf("event-%d", i), RoutingKey: "asset-1", Profile: "synth-small", SchemaVersion: 1, EventTimeUnixMs: int64(i)}},
		}
	}
	var wg sync.WaitGroup
	for _, batch := range want {
		wg.Go(func() {
			_, err := sink.Store(t.Context(), server.Batch{
				Envelope: batch, Media: "application/json", ReceivedAt: time.Now(),
				Result: gate.Result{Accepted: batch.Events},
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()

	decoder, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer decoder.Close()
	for _, batch := range want {
		msg := js.msgs[batch.BatchId]
		if msg == nil || msg.Header.Get("Content-Encoding") != "zstd" {
			t.Fatalf("batch %s: missing zstd message: %v", batch.BatchId, msg)
		}
		raw, err := decoder.DecodeAll(msg.Data, nil)
		if err != nil {
			t.Fatalf("batch %s: %v", batch.BatchId, err)
		}
		var got pb.EventBatch
		if err := proto.Unmarshal(raw, &got); err != nil {
			t.Fatalf("batch %s: %v", batch.BatchId, err)
		}
		if !proto.Equal(&got, batch) {
			t.Fatalf("batch %s: got %v, want %v", batch.BatchId, &got, batch)
		}
	}
}

package sinkjs

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/ingest-go/internal/server"
	"github.com/cloud4-final/jammy-application/libs/go/gate"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type quarantineJS struct {
	jetstream.JetStream
	mu        sync.Mutex
	missing   bool
	blockAck  bool
	failIDs   map[string]bool
	quarantin map[string]int
	raw       map[string]int
}

func newQuarantineJS() *quarantineJS {
	return &quarantineJS{failIDs: map[string]bool{}, quarantin: map[string]int{}, raw: map[string]int{}}
}

func (j *quarantineJS) PublishMsg(_ context.Context, msg *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	id := msg.Header.Get("Nats-Msg-Id")
	j.raw[id]++
	return &jetstream.PubAck{Duplicate: j.raw[id] > 1}, nil
}

func (j *quarantineJS) PublishMsgAsync(msg *nats.Msg, _ ...jetstream.PublishOpt) (jetstream.PubAckFuture, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.missing {
		return nil, jetstream.ErrStreamNotFound
	}
	future := &ackFuture{ok: make(chan *jetstream.PubAck, 1), err: make(chan error, 1), msg: msg}
	id := msg.Header.Get("Nats-Msg-Id")
	switch {
	case j.blockAck:
	case j.failIDs[id]:
		future.err <- errors.New("ack lost")
	default:
		j.quarantin[id]++
		future.ok <- &jetstream.PubAck{Duplicate: j.quarantin[id] > 1}
	}
	return future, nil
}

type ackFuture struct {
	ok  chan *jetstream.PubAck
	err chan error
	msg *nats.Msg
}

func (f *ackFuture) Ok() <-chan *jetstream.PubAck { return f.ok }
func (f *ackFuture) Err() <-chan error            { return f.err }
func (f *ackFuture) Msg() *nats.Msg               { return f.msg }

func rejectedBatch(batchID string, rejected int, accepted int) server.Batch {
	batch := &pb.EventBatch{BatchId: batchID, ProducerId: "test"}
	result := gate.Result{}
	for i := range rejected + accepted {
		event := &pb.Event{EventId: fmt.Sprintf("%s-e%d", batchID, i), RoutingKey: "asset-1", Profile: "synth-small", SchemaVersion: 1}
		batch.Events = append(batch.Events, event)
		if i < rejected {
			result.Rejected = append(result.Rejected, gate.Rejection{Event: event, Reason: "bad_payload"})
		} else {
			result.Accepted = append(result.Accepted, event)
		}
	}
	return server.Batch{Envelope: batch, Media: protobuf, ReceivedAt: time.Now(), IngestID: "ingest-1", Result: result}
}

func TestAllRejectedMissingStreamReturnsError(t *testing.T) {
	js := newQuarantineJS()
	js.missing = true
	sink, _ := newTestSink(t, js, time.Second)
	if _, err := sink.Store(t.Context(), rejectedBatch("b-missing", 2, 0)); err == nil {
		t.Fatal("Store returned nil error with no quarantine stream")
	}
}

func TestAllRejectedPublishTimeoutReturnsError(t *testing.T) {
	js := newQuarantineJS()
	js.blockAck = true
	sink, _ := newTestSink(t, js, time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := sink.Store(ctx, rejectedBatch("b-timeout", 2, 0)); err == nil {
		t.Fatal("Store returned nil error when quarantine acks never arrived")
	}
}

func TestAllRejectedPartialAckRetryConverges(t *testing.T) {
	js := newQuarantineJS()
	js.failIDs["b-partial:q:1"] = true
	sink, _ := newTestSink(t, js, time.Second)
	batch := rejectedBatch("b-partial", 2, 0)
	if _, err := sink.Store(t.Context(), batch); err == nil {
		t.Fatal("first attempt returned nil error with one unacked quarantine message")
	}
	delete(js.failIDs, "b-partial:q:1")
	duplicate, err := sink.Store(t.Context(), batch)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if duplicate {
		t.Fatal("retry reported duplicate although one message was newly stored")
	}
	if len(js.quarantin) != 2 || js.quarantin["b-partial:q:0"] != 2 || js.quarantin["b-partial:q:1"] != 1 {
		t.Fatalf("quarantine publishes = %v, want q:0 deduplicated and q:1 stored once", js.quarantin)
	}
	duplicate, err = sink.Store(t.Context(), batch)
	if err != nil || !duplicate {
		t.Fatalf("third attempt = (%v, %v), want duplicate without error", duplicate, err)
	}
}

func TestMixedBatchQuarantineFailureStill202(t *testing.T) {
	js := newQuarantineJS()
	js.missing = true
	sink, reader := newTestSink(t, js, time.Second)
	duplicate, err := sink.Store(t.Context(), rejectedBatch("b-mixed", 1, 1))
	if err != nil || duplicate {
		t.Fatalf("Store = (%v, %v), want (false, nil)", duplicate, err)
	}
	if js.raw["b-mixed"] != 1 {
		t.Fatalf("raw publishes = %v", js.raw)
	}
	if got := counts(t, reader, "jammy_ingest_quarantine_failures"); got["bad_payload"] != 1 {
		t.Fatalf("quarantine failures = %v, want bad_payload 1", got)
	}
}

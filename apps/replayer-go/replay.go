package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/codec"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	batchPath  = "/v1/batches"
	maxDecoded = 64 << 20
)

// Receipt is the durable record of one replayed raw-b message, keyed by stream
// sequence. Accepted and Rejected are nil when A answered with a duplicate:
// A did not say how many events it took, so the counts are unknown.
type Receipt struct {
	Seq          uint64 `json:"seq"`
	BatchID      string `json:"batch_id"`
	Events       int    `json:"events"`
	Target       string `json:"target"`
	ReceivedAtMs int64  `json:"received_at_ms"`
	PostedAtMs   int64  `json:"posted_at_ms"`
	Duplicate    bool   `json:"duplicate"`
	Accepted     *int   `json:"accepted"`
	Rejected     *int   `json:"rejected"`
	SourceSHA256 string `json:"source_sha256,omitempty"`
}

// ingestReceipt is the 202 body of A ingest.
type ingestReceipt struct {
	BatchID   string `json:"batch_id"`
	Accepted  int    `json:"accepted"`
	Rejected  int    `json:"rejected"`
	Duplicate bool   `json:"duplicate"`
}

type replayer struct {
	consumer  jetstream.Consumer
	stream    jetstream.Stream
	selection []selectedBatch
	receipts  jetstream.KeyValue
	lease     interface{ Check(context.Context) error }
	client    *http.Client
	targets   []string
	secret    []byte
	interval  time.Duration // minimum time between POSTs (rate limit)
	retry     time.Duration // wait after every target failed
	now       func() time.Time

	batches metric.Int64Counter
	last    time.Time
}

// errAllTargets means no A ingest answered 202; the same message is retried.
var errAllTargets = errors.New("no target answered 202")

// Run replays until the consumer has nothing pending. It never deletes from the stream.
func (r *replayer) Run(ctx context.Context) error {
	if len(r.selection) != 0 {
		return r.runSelected(ctx)
	}
	for {
		batch, err := r.consumer.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			return err
		}
		got := false
		for msg := range batch.Messages() {
			got = true
			if err := r.handle(ctx, msg); err != nil {
				return err
			}
		}
		if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) && !errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !got {
			info, err := r.consumer.Info(ctx)
			if err != nil {
				return err
			}
			if info.NumPending == 0 && info.NumAckPending == 0 {
				slog.Info("Replay complete", "acked_stream_seq", info.AckFloor.Stream)
				return nil
			}
		}
	}
}

// handle stores a receipt before it acknowledges. A receipt already stored for
// the sequence, by a run that stopped before its ACK, is reused without a POST.
func (r *replayer) handle(ctx context.Context, msg jetstream.Msg) error {
	meta, err := msg.Metadata()
	if err != nil {
		return err
	}
	key := strconv.FormatUint(meta.Sequence.Stream, 10)
	if _, err := r.receipts.Get(ctx, key); err == nil {
		r.batches.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "reused")))
		return msg.DoubleAck(ctx)
	} else if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	// Keep the message while no target accepts it; the lease is read before every attempt.
	receipt, err := r.replay(ctx, msg.Data(), msg.Headers(), meta.Sequence.Stream, 0)
	for errors.Is(err, errAllTargets) {
		slog.Warn("No replay target answered 202; retrying", "stream_seq", meta.Sequence.Stream)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.retry):
		}
		if err := msg.InProgress(); err != nil {
			return err
		}
		receipt, err = r.replay(ctx, msg.Data(), msg.Headers(), meta.Sequence.Stream, 0)
	}
	if err != nil {
		return err
	}
	value, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if _, err := r.receipts.Put(ctx, key, value); err != nil {
		return fmt.Errorf("store receipt: %w", err)
	}
	result := "accepted"
	if receipt.Duplicate {
		result = "duplicate"
	}
	r.batches.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return msg.DoubleAck(ctx)
}

func (r *replayer) replay(ctx context.Context, data []byte, h nats.Header, seq uint64, expectedEvents int) (Receipt, error) {
	batchID := h.Get("Nats-Msg-Id")
	receivedMs, err := strconv.ParseInt(h.Get("Jammy-Received-At-Ms"), 10, 64)
	if batchID == "" || err != nil || receivedMs <= 0 {
		return Receipt{}, fmt.Errorf("stream seq %d lacks Nats-Msg-Id or Jammy-Received-At-Ms", seq)
	}
	batch, _, err := codec.DecodeBatch(data, h.Get("Content-Type"), h.Get("Content-Encoding"), maxDecoded, maxDecoded)
	if err != nil {
		return Receipt{}, fmt.Errorf("stream seq %d: %w", seq, err)
	}
	if batch.BatchId != batchID {
		return Receipt{}, fmt.Errorf("stream seq %d: batch_id %q differs from Nats-Msg-Id %q", seq, batch.BatchId, batchID)
	}
	if expectedEvents != 0 && len(batch.Events) != expectedEvents {
		return Receipt{}, fmt.Errorf("stream seq %d: got %d events, want %d", seq, len(batch.Events), expectedEvents)
	}
	for _, target := range r.targets {
		if wait := r.interval - r.now().Sub(r.last); wait > 0 {
			select {
			case <-ctx.Done():
				return Receipt{}, ctx.Err()
			case <-time.After(wait):
			}
		}
		if err := r.lease.Check(ctx); err != nil {
			return Receipt{}, err
		}
		r.last = r.now()
		got, err := r.post(ctx, target, data, h, receivedMs)
		if err != nil {
			slog.Warn("Replay POST failed", "target", target, "batch_id", batchID, "error", err)
			continue
		}
		if got.BatchID != batchID {
			return Receipt{}, fmt.Errorf("target %s answered for batch %q, want %q", target, got.BatchID, batchID)
		}
		receipt := Receipt{
			Seq: seq, BatchID: batchID, Events: len(batch.Events), Target: target,
			ReceivedAtMs: receivedMs, PostedAtMs: r.last.UnixMilli(), Duplicate: got.Duplicate,
		}
		if !got.Duplicate {
			receipt.Accepted, receipt.Rejected = &got.Accepted, &got.Rejected
		}
		return receipt, nil
	}
	return Receipt{}, errAllTargets
}

func (r *replayer) post(ctx context.Context, target string, body []byte, headers nats.Header, receivedMs int64) (ingestReceipt, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target+batchPath, bytes.NewReader(body))
	if err != nil {
		return ingestReceipt{}, err
	}
	ts := r.now().Unix()
	req.Header.Set("Content-Type", headers.Get("Content-Type"))
	if encoding := headers.Get("Content-Encoding"); encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	req.Header.Set(hmacauth.ReplayHeaders.KeyID, hmacauth.ReplayKeyID)
	req.Header.Set(hmacauth.ReplayHeaders.Timestamp, strconv.FormatInt(ts, 10))
	req.Header.Set(hmacauth.ReplayHeaders.Signature, hmacauth.SignReplay(r.secret, ts, http.MethodPost, batchPath, body, receivedMs))
	req.Header.Set(hmacauth.ReplayReceivedAtHeader, strconv.FormatInt(receivedMs, 10))
	resp, err := r.client.Do(req)
	if err != nil {
		return ingestReceipt{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return ingestReceipt{}, err
	}
	if resp.StatusCode != http.StatusAccepted {
		return ingestReceipt{}, fmt.Errorf("HTTP %d: %s", resp.StatusCode, bytes.TrimSpace(data))
	}
	var got ingestReceipt
	if err := json.Unmarshal(data, &got); err != nil {
		return ingestReceipt{}, fmt.Errorf("decode receipt: %w", err)
	}
	return got, nil
}

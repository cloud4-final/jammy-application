package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"

	"github.com/nats-io/nats.go/jetstream"
)

type selectedBatch struct {
	Sequence uint64 `json:"seq"`
	BatchID  string `json:"batch_id"`
	SHA256   string `json:"sha256"`
	Events   int    `json:"events"`
}

func (cfg *settings) loadSelection() error {
	path, enabled := os.LookupEnv("REPLAY_SELECTION_FILE")
	if !enabled {
		return nil
	}
	epoch, err := strconv.ParseInt(os.Getenv("REPLAY_EXPECTED_EPOCH"), 10, 64)
	if err != nil || epoch < 1 || len(cfg.targets) != 1 || cfg.bucket == "replay-receipts" {
		return errors.New("selected replay requires a positive REPLAY_EXPECTED_EPOCH, one target and a dedicated receipt bucket")
	}
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("read REPLAY_SELECTION_FILE: %w", err)
	}
	selection, readErr := readSelection(file, cfg.stream)
	if err := errors.Join(readErr, file.Close()); err != nil {
		return fmt.Errorf("read replay selection: %w", err)
	}
	cfg.selection = selection
	cfg.expectedEpoch = epoch
	cfg.jetStreamDomain = os.Getenv("REPLAY_JETSTREAM_DOMAIN")
	return nil
}

func readSelection(file io.Reader, stream string) ([]selectedBatch, error) {
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || len(data) > limit {
		return nil, errors.New("cannot read bounded replay selection")
	}
	var plan struct {
		Stream  string          `json:"stream"`
		Batches []selectedBatch `json:"batches"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&plan); err != nil {
		return nil, fmt.Errorf("invalid replay selection: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF || plan.Stream != stream || len(plan.Batches) == 0 {
		return nil, errors.New("selection must contain one document with the configured stream and at least one batch")
	}
	var previous uint64
	ids := make(map[string]bool, len(plan.Batches))
	for _, batch := range plan.Batches {
		digest, err := hex.DecodeString(batch.SHA256)
		if batch.Sequence <= previous || batch.BatchID == "" || ids[batch.BatchID] || batch.Events < 1 ||
			err != nil || len(digest) != sha256.Size || hex.EncodeToString(digest) != batch.SHA256 {
			return nil, fmt.Errorf("invalid or repeated selection entry at stream seq %d", batch.Sequence)
		}
		previous, ids[batch.BatchID] = batch.Sequence, true
	}
	return plan.Batches, nil
}

// Check every selected source before the first POST, without creating a consumer.
func (r *replayer) runSelected(ctx context.Context) error {
	var totalBytes int
	messages := make([]*jetstream.RawStreamMsg, 0, len(r.selection))
	for _, batch := range r.selection {
		msg, err := r.stream.GetMsg(ctx, batch.Sequence)
		if err != nil {
			return fmt.Errorf("get selected seq %d: %w", batch.Sequence, err)
		}
		if msg.Sequence != batch.Sequence || msg.Header.Get("Nats-Msg-Id") != batch.BatchID ||
			fmt.Sprintf("%x", sha256.Sum256(msg.Data)) != batch.SHA256 {
			return fmt.Errorf("selected seq %d does not match its original batch and SHA-256", batch.Sequence)
		}
		totalBytes += len(msg.Data)
		if totalBytes > maxDecoded {
			return errors.New("selected replay payloads exceed 64 MiB; split the selection")
		}
		messages = append(messages, msg)
	}
	for i, msg := range messages {
		if err := r.sendSelected(ctx, msg, r.selection[i]); err != nil {
			return err
		}
	}
	return nil
}

func (r *replayer) sendSelected(ctx context.Context, msg *jetstream.RawStreamMsg, batch selectedBatch) error {
	key := strconv.FormatUint(batch.Sequence, 10)
	entry, err := r.receipts.Get(ctx, key)
	if err == nil {
		var receipt Receipt
		if json.Unmarshal(entry.Value(), &receipt) != nil || receipt.Seq != batch.Sequence ||
			receipt.BatchID != batch.BatchID || receipt.Events != batch.Events || receipt.SourceSHA256 != batch.SHA256 ||
			!validSelectedReceipt(receipt, batch) {
			return fmt.Errorf("receipt at seq %d does not match selected batch", batch.Sequence)
		}
		slog.Info("Selected replay reused receipt", "stream_seq", batch.Sequence, "batch_id", batch.BatchID)
		return nil
	}
	if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	receipt, err := r.replay(ctx, msg.Data, msg.Header, batch.Sequence, batch.Events)
	if err != nil {
		return fmt.Errorf("replay selected seq %d: %w", batch.Sequence, err)
	}
	if !validSelectedReceipt(receipt, batch) {
		return fmt.Errorf("selected seq %d was not fully accepted; reconcile A before retry", batch.Sequence)
	}
	receipt.SourceSHA256 = batch.SHA256
	value, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if _, err := r.receipts.Create(ctx, key, value); err != nil {
		return fmt.Errorf("create selected receipt for seq %d: %w", batch.Sequence, err)
	}
	slog.Info("Selected replay receipt stored", "stream_seq", batch.Sequence, "batch_id", batch.BatchID,
		"events", batch.Events, "source_sha256", batch.SHA256, "duplicate", receipt.Duplicate,
		"accepted", receipt.Accepted, "rejected", receipt.Rejected)
	return nil
}

func validSelectedReceipt(receipt Receipt, batch selectedBatch) bool {
	if receipt.Duplicate {
		return receipt.Accepted == nil && receipt.Rejected == nil
	}
	return receipt.Accepted != nil && *receipt.Accepted == batch.Events &&
		receipt.Rejected != nil && *receipt.Rejected == 0
}

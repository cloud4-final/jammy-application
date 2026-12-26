package sourcejs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strconv"
	"time"

	"github.com/cloud4-final/jammy-application/apps/processor-go/internal/aggregate"
	"github.com/cloud4-final/jammy-application/apps/processor-go/internal/state"
	"github.com/cloud4-final/jammy-application/libs/go/codec"
	"github.com/cloud4-final/jammy-application/libs/go/gate"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/nats-io/nats.go/jetstream"
)

type Committer interface {
	Commit(context.Context, []state.Batch) ([]bool, error)
}

type processError struct {
	failed int
	commit bool
	cause  error
}

func (e processError) Error() string { return e.cause.Error() }
func (e processError) Unwrap() error { return e.cause }

func FailedCount(err error) int {
	var failed processError
	if errors.As(err, &failed) {
		return failed.failed
	}
	return 0
}

// CommitFailed reports whether Process failed because the DB commit failed,
// as opposed to a poison message that could not be terminated.
func CommitFailed(err error) bool {
	var failed processError
	return errors.As(err, &failed) && failed.commit
}

const (
	nakBase = 2 * time.Second
	nakMax  = time.Minute
)

// nakBackoff is the delay before jitter for the nth delivery:
// 2s x 2^(n-1), capped at 60s.
func nakBackoff(numDelivered uint64) time.Duration {
	n := max(numDelivered, 1)
	if n > 6 {
		return nakMax
	}
	return min(nakBase<<(n-1), nakMax)
}

// nakDelay applies +/-20% jitter to nakBackoff.
func nakDelay(numDelivered uint64) time.Duration {
	return time.Duration(float64(nakBackoff(numDelivered)) * (0.8 + 0.4*rand.Float64()))
}

var errBatchID = errors.New("Nats-Msg-Id does not match batch_id")

func Process(ctx context.Context, store Committer, messages []jetstream.Msg, maxDeliver int, decodeLimit int64, retryBudget time.Duration, recordPoison func(), recordDeadLetter func(n int)) ([]bool, time.Time, error) {
	batches := make([]state.Batch, 0, len(messages))
	valid := make([]jetstream.Msg, 0, len(messages))
	receivedTimes := make([]time.Time, 0, len(messages))
	var rejected error
	var rejectedCount int
	for _, message := range messages {
		batch, received, err := decode(message, decodeLimit)
		if err != nil {
			termErr := message.Term()
			switch {
			case termErr == nil:
				recordPoison()
				logPoison(ctx, message, err)
				continue
			case errors.Is(termErr, jetstream.ErrMsgAlreadyAckd):
				continue
			default:
				err = errors.Join(err, termErr)
			}
			rejected = err
			rejectedCount++
			continue
		}
		batches = append(batches, batch)
		valid = append(valid, message)
		receivedTimes = append(receivedTimes, received)
	}
	if len(valid) == 0 {
		if rejected == nil {
			return nil, time.Time{}, nil
		}
		return nil, time.Time{}, processError{failed: rejectedCount, cause: rejected}
	}
	ack := func(i int) {
		// A failed ack is safe to retry because the DB claim is durable.
		if err := valid[i].Ack(); err != nil {
			slog.WarnContext(ctx, "Processor message ack failed", "batch_id", batches[i].ID, "error", err)
		}
	}
	// retryBudget stays below ACK_WAIT: JetStream redelivers messages held longer.
	budget, cancel := context.WithTimeout(ctx, retryBudget)
	defer cancel()
	duplicates, err := store.Commit(ctx, batches)
	if err == nil {
		for i := range valid {
			ack(i)
		}
		if rejected != nil {
			err = processError{failed: rejectedCount, cause: rejected}
		}
		return duplicates, receivedTimes[len(receivedTimes)-1], err
	}

	// Retry independently so a bad batch cannot exhaust a healthy batch's deliveries.
	// A fenced or canceled worker, or a stalled database, cannot make progress by retrying.
	retry := len(valid) > 1 && !errors.Is(err, leasefence.ErrFenced)
	duplicates = nil
	var receivedAt time.Time
	var commitErr error
	dead, failed := 0, 0
	for i, message := range valid {
		batchErr := err
		// Only a batch that failed on its own may be dead-lettered.
		judged := len(valid) == 1
		if retry && budget.Err() == nil {
			var result []bool
			result, batchErr = store.Commit(budget, batches[i:i+1])
			if batchErr == nil {
				duplicates = append(duplicates, result...)
				receivedAt = receivedTimes[i]
				ack(i)
				continue
			}
			if errors.Is(batchErr, leasefence.ErrFenced) {
				retry, err = false, batchErr
			}
			judged = budget.Err() == nil
		}
		if commitErr == nil || errors.Is(batchErr, leasefence.ErrFenced) {
			commitErr = batchErr
		}
		meta, metaErr := message.Metadata()
		switch {
		case metaErr != nil:
			failed++
			_ = message.NakWithDelay(nakDelay(1))
		// A worker losing its lease or shutting down must not dead-letter messages
		// another worker can still commit. MaxDeliver still applies on the server.
		case judged && ctx.Err() == nil && !errors.Is(batchErr, leasefence.ErrFenced) && meta.NumDelivered >= uint64(maxDeliver):
			dead++
			if termErr := message.TermWithReason("max_deliver"); termErr != nil {
				slog.WarnContext(ctx, "Processor message terminate failed", "stream", meta.Stream, "stream_seq", meta.Sequence.Stream, "error", termErr)
			}
			slog.ErrorContext(ctx, "Processor message reached max deliveries",
				"stream", meta.Stream, "stream_seq", meta.Sequence.Stream, "num_delivered", meta.NumDelivered,
				"batch_id", batches[i].ID, "error", batchErr)
		default:
			failed++
			_ = message.NakWithDelay(nakDelay(meta.NumDelivered))
		}
	}
	if dead > 0 {
		recordDeadLetter(dead)
	}
	if commitErr != nil {
		return duplicates, receivedAt, processError{failed: failed + rejectedCount, commit: true, cause: errors.Join(commitErr, rejected)}
	}
	if rejected != nil {
		return duplicates, receivedAt, processError{failed: rejectedCount, cause: rejected}
	}
	return duplicates, receivedAt, nil
}

// logPoison records a terminated undecodable message: it is gone for good, so
// the log is the only trace of its stream position and batch id.
func logPoison(ctx context.Context, message jetstream.Msg, cause error) {
	attrs := []any{"batch_id", message.Headers().Get("Nats-Msg-Id")}
	if meta, err := message.Metadata(); err == nil {
		attrs = append(attrs, "stream", meta.Stream, "stream_seq", meta.Sequence.Stream)
	}
	slog.WarnContext(ctx, "Processor poison message terminated", append(attrs, "error", cause)...)
}

func decode(message jetstream.Msg, limit int64) (state.Batch, time.Time, error) {
	headers := message.Headers()
	// Ingest can re-encode JSON and partially valid batches, so the
	// consumer needs headroom above the HTTP wire limit.
	batch, _, err := codec.DecodeBatch(message.Data(), headers.Get("Content-Type"), headers.Get("Content-Encoding"), limit, limit)
	if err != nil {
		return state.Batch{}, time.Time{}, err
	}
	if batch.BatchId != headers.Get("Nats-Msg-Id") {
		return state.Batch{}, time.Time{}, errBatchID
	}
	millis, err := strconv.ParseInt(headers.Get("Jammy-Received-At-Ms"), 10, 64)
	if err != nil {
		return state.Batch{}, time.Time{}, fmt.Errorf("raw message is missing its receive time")
	}
	events := make([]aggregate.Event, len(batch.Events))
	for i, e := range batch.Events {
		value, err := gate.ProjectPrimaryValue(e)
		if err != nil {
			return state.Batch{}, time.Time{}, err
		}
		charge, err := gate.ProjectSocPct(e)
		if err != nil {
			return state.Batch{}, time.Time{}, err
		}
		events[i] = aggregate.Event{
			Profile: e.Profile, RoutingKey: e.RoutingKey, Time: time.UnixMilli(e.EventTimeUnixMs).UTC(),
			Value: value, SocPct: charge,
		}
	}
	return state.Batch{ID: batch.BatchId, Events: events, SourceEventsSHA256: sourceEventsSHA256(batch.Events)},
		time.UnixMilli(millis).UTC(), nil
}

// Use only identifiers and exact payload bytes, which are also retained in raw Parquet.
func sourceEventsSHA256(events []*pb.Event) string {
	if len(events) == 0 {
		return ""
	}
	entries := make([]string, 0, len(events))
	for _, event := range events {
		entries = append(entries, fmt.Sprintf("%d:%s%x\n", len(event.EventId), event.EventId, sha256.Sum256(event.Payload)))
	}
	slices.Sort(entries)
	digest := sha256.New()
	for _, entry := range entries {
		digest.Write([]byte(entry))
	}
	return hex.EncodeToString(digest.Sum(nil))
}

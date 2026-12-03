package sourcejs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/cloud4-final/jammy-application/apps/processor-go/internal/aggregate"
	"github.com/cloud4-final/jammy-application/apps/processor-go/internal/state"
	"github.com/cloud4-final/jammy-application/libs/go/codec"
	"github.com/cloud4-final/jammy-application/libs/go/gate"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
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

func Process(ctx context.Context, store Committer, messages []jetstream.Msg, maxDeliver int, recordPoison func(), recordDeadLetter func(n int)) ([]bool, time.Time, error) {
	batches := make([]state.Batch, 0, len(messages))
	valid := make([]jetstream.Msg, 0, len(messages))
	var receivedAt time.Time
	var rejected error
	var rejectedCount int
	for _, message := range messages {
		batch, received, err := decode(message)
		if err != nil {
			termErr := message.Term()
			switch {
			case termErr == nil:
				recordPoison()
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
		receivedAt = received
	}
	if len(valid) == 0 {
		if rejected == nil {
			return nil, time.Time{}, nil
		}
		return nil, time.Time{}, processError{failed: rejectedCount, cause: rejected}
	}
	duplicates, err := store.Commit(ctx, batches)
	if err != nil {
		dead := 0
		// A fenced pod must not dead-letter messages another lease holder can still commit.
		// Known limit: the server stops redelivery at consumer MaxDeliver even without Term.
		fenced := errors.Is(err, leasefence.ErrFenced)
		for i, message := range valid {
			meta, metaErr := message.Metadata()
			switch {
			case metaErr != nil:
				_ = message.NakWithDelay(nakDelay(1))
			case !fenced && meta.NumDelivered >= uint64(maxDeliver):
				dead++
				if termErr := message.TermWithReason("max_deliver"); termErr != nil {
					slog.WarnContext(ctx, "Processor message terminate failed", "stream", meta.Stream, "stream_seq", meta.Sequence.Stream, "error", termErr)
				}
				slog.ErrorContext(ctx, "Processor message reached max deliveries",
					"stream", meta.Stream, "stream_seq", meta.Sequence.Stream, "num_delivered", meta.NumDelivered,
					"batch_id", batches[i].ID, "error", err)
			default:
				_ = message.NakWithDelay(nakDelay(meta.NumDelivered))
			}
		}
		if dead > 0 {
			recordDeadLetter(dead)
		}
		return nil, time.Time{}, processError{failed: len(valid) - dead + rejectedCount, commit: true, cause: err}
	}
	for i, message := range valid {
		// A failed ack is safe to retry because the DB claim is durable.
		if err := message.Ack(); err != nil {
			slog.WarnContext(ctx, "Processor message ack failed", "batch_id", batches[i].ID, "error", err)
		}
	}
	if rejected != nil {
		return duplicates, receivedAt, processError{failed: rejectedCount, cause: rejected}
	}
	return duplicates, receivedAt, nil
}

func decode(message jetstream.Msg) (state.Batch, time.Time, error) {
	headers := message.Headers()
	// Ingest can re-encode JSON and partially valid batches, so the
	// consumer needs headroom above the HTTP wire limit.
	const limit = 64 << 20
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
		events[i] = aggregate.Event{Profile: e.Profile, RoutingKey: e.RoutingKey, Time: time.UnixMilli(e.EventTimeUnixMs).UTC(), Value: value}
	}
	return state.Batch{ID: batch.BatchId, Events: events}, time.UnixMilli(millis).UTC(), nil
}

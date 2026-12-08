package sourcejs

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	fetchWait = time.Second
	idleWait  = 200 * time.Millisecond
	RetryWait = time.Second
	// flushAttempts bounds in-process retries of a transient failure before
	// the batch is returned to JetStream with a delayed NAK.
	flushAttempts = 3
	nakBaseDelay  = 5 * time.Second
	nakMaxDelay   = 60 * time.Second
	// permanentReason is the Term reason for a batch whose flush failed with
	// a permanent error.
	permanentReason = "permanent_error"
)

// retryWait is the in-process backoff step between flush attempts. Tests
// shorten it; production code never changes it.
var retryWait = RetryWait

// Run owns a stream's pull and flush cycle. A failed flush keeps its original
// batch so an in-process retry uses the same sequence bounds and object keys.
// A permanent failure (see permanentFlushError) terminates the batch at once
// and reports it through deadLetter. A transient failure is retried
// flushAttempts times, then NAKed with backoff and redelivered without limit.
// After a batch is NAKed, retried is called once per message with its retry reason.
func Run(ctx context.Context, consumer jetstream.Consumer, flushBytes int64, interval, ackWait, drainTimeout time.Duration,
	flush func(context.Context, []jetstream.Msg) error, unacked func(int), deadLetter func(context.Context),
	retried func(context.Context, string)) error {
	var pending []jetstream.Msg
	positions := make(map[uint64]int)
	var size int64
	var deadline time.Time
	drain, cancelDrain := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelDrain(nil)
	go func() {
		select {
		case <-ctx.Done():
			if pause(drain, drainTimeout) {
				cancelDrain(context.DeadlineExceeded)
			}
		case <-drain.Done():
		}
	}()
	write := func() error {
		if len(pending) == 0 {
			return nil
		}
		progressCtx, cancelProgress := context.WithCancel(drain)
		var progress sync.WaitGroup
		messages := pending
		progress.Go(func() { KeepAckDeadline(progressCtx, messages, ackWait) })
		finish := func() {
			cancelProgress()
			progress.Wait()
		}
		defer finish()
		reset := func() {
			pending = nil
			clear(positions)
			size = 0
			deadline = time.Time{}
			unacked(0)
		}
		for attempt := 1; ; attempt++ {
			err := flush(drain, pending)
			if err == nil {
				reset()
				return nil
			}
			if ctx.Err() == nil {
				if permanentFlushError(err) {
					finish()
					terminate(ctx, pending, err, deadLetter)
					reset()
					return nil
				}
				if attempt >= flushAttempts {
					finish()
					settle(ctx, pending, err, retried)
					reset()
					return nil
				}
				if pause(ctx, time.Duration(attempt)*retryWait) {
					continue
				}
			}
			if drainTimeout <= 0 || !pause(drain, RetryWait) {
				return err
			}
		}
	}
	for ctx.Err() == nil {
		wait := fetchWait
		if !deadline.IsZero() {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				if err := write(); err != nil {
					return err
				}
				continue
			}
			wait = min(wait, remaining)
		}
		batch, err := consumer.Fetch(64, jetstream.FetchMaxWait(wait))
		if err != nil {
			return errors.Join(err, write())
		}
		count := 0
		for message := range batch.Messages() {
			count++
			if meta, err := message.Metadata(); err == nil {
				sequence := meta.Sequence.Stream
				if position, exists := positions[sequence]; exists {
					pending[position] = message
					continue
				}
				positions[sequence] = len(pending)
			}
			if len(pending) == 0 {
				deadline = time.Now().Add(interval)
			}
			size += int64(len(message.Data()))
			pending = append(pending, message)
			unacked(len(pending))
			if size >= flushBytes || !time.Now().Before(deadline) {
				if err := write(); err != nil {
					return err
				}
			}
		}
		if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) {
			return errors.Join(err, write())
		}
		if count == 0 {
			wait := idleWait
			if !deadline.IsZero() {
				wait = min(wait, time.Until(deadline))
			}
			pause(ctx, wait)
		}
	}
	return write()
}

// settle hands a batch whose transient failure outlasted every in-process
// attempt back to JetStream with a delayed NAK. It never terminates.
func settle(ctx context.Context, messages []jetstream.Msg, cause error, retried func(context.Context, string)) {
	reason := RetryReason(cause)
	for _, message := range messages {
		var delivered uint64 = 1
		var stream string
		var sequence uint64
		if meta, err := message.Metadata(); err == nil {
			delivered, stream, sequence = meta.NumDelivered, meta.Stream, meta.Sequence.Stream
		}
		if err := message.NakWithDelay(ArchiveNakDelay(delivered)); err != nil && !errors.Is(err, jetstream.ErrMsgAlreadyAckd) {
			slog.WarnContext(ctx, "JetStream archive nak failed", "stream", stream, "stream_seq", sequence, "error", err)
		}
		if retried != nil {
			retried(ctx, reason)
		}
	}
}

// terminate ends a batch whose flush failed with a permanent error and
// reports each message through deadLetter.
func terminate(ctx context.Context, messages []jetstream.Msg, cause error, deadLetter func(context.Context)) {
	for _, message := range messages {
		var delivered uint64 = 1
		var stream string
		var sequence uint64
		if meta, err := message.Metadata(); err == nil {
			delivered, stream, sequence = meta.NumDelivered, meta.Stream, meta.Sequence.Stream
		}
		if err := message.TermWithReason(permanentReason); err != nil && !errors.Is(err, jetstream.ErrMsgAlreadyAckd) {
			slog.WarnContext(ctx, "JetStream archive terminate failed", "stream", stream, "stream_seq", sequence, "error", err)
		}
		if deadLetter != nil {
			deadLetter(ctx)
		}
		slog.ErrorContext(ctx, "JetStream archive message dead-lettered after a permanent flush error",
			"stream", stream, "stream_seq", sequence, "num_delivered", delivered,
			"batch_id", message.Headers().Get("Nats-Msg-Id"), "error", cause)
	}
}

// ArchiveNakDelay is 5s * 2^(n-1), capped at 60s, with +/-20% jitter.
func ArchiveNakDelay(delivered uint64) time.Duration {
	delay := nakMaxDelay
	if delivered < 5 {
		delay = min(nakMaxDelay, nakBaseDelay<<(max(delivered, 1)-1))
	}
	return time.Duration(float64(delay) * (0.8 + 0.4*rand.Float64()))
}

// KeepAckDeadline marks the messages in progress until ctx ends.
func KeepAckDeadline(ctx context.Context, messages []jetstream.Msg, ackWait time.Duration) {
	ticker := time.NewTicker(max(250*time.Millisecond, ackWait/2))
	defer ticker.Stop()
	for {
		for _, message := range messages {
			_ = message.InProgress()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func pause(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

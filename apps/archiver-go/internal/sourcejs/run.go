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
	// flushAttempts bounds in-process retries before the batch is returned to
	// JetStream, so each further attempt counts against MaxDeliver.
	flushAttempts = 3
	nakBaseDelay  = 5 * time.Second
	nakMaxDelay   = 60 * time.Second
)

// Run owns a stream's pull and flush cycle. A failed flush keeps its original
// batch so an in-process retry uses the same sequence bounds and object keys.
// After flushAttempts failures the batch is NAKed with backoff, or terminated
// on its last delivery (maxDeliver) and reported through deadLetter.
func Run(ctx context.Context, consumer jetstream.Consumer, flushBytes int64, interval, ackWait, drainTimeout time.Duration,
	maxDeliver int, flush func(context.Context, []jetstream.Msg) error, unacked func(int), deadLetter func(context.Context)) error {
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
		progress.Go(func() { keepAckDeadline(progressCtx, messages, ackWait) })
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
				if attempt >= flushAttempts {
					finish()
					settle(ctx, pending, maxDeliver, err, deadLetter)
					reset()
					return nil
				}
				if pause(ctx, time.Duration(attempt)*RetryWait) {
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

// settle hands a batch that failed every in-process attempt back to
// JetStream: NAK with backoff, or terminate it on its last delivery.
func settle(ctx context.Context, messages []jetstream.Msg, maxDeliver int, cause error, deadLetter func(context.Context)) {
	for _, message := range messages {
		var delivered uint64 = 1
		var stream string
		var sequence uint64
		if meta, err := message.Metadata(); err == nil {
			delivered, stream, sequence = meta.NumDelivered, meta.Stream, meta.Sequence.Stream
		}
		if maxDeliver > 0 && delivered >= uint64(maxDeliver) {
			if err := message.TermWithReason("max_deliver"); err != nil && !errors.Is(err, jetstream.ErrMsgAlreadyAckd) {
				slog.WarnContext(ctx, "JetStream archive terminate failed", "stream", stream, "stream_seq", sequence, "error", err)
			}
			if deadLetter != nil {
				deadLetter(ctx)
			}
			slog.ErrorContext(ctx, "JetStream archive message dead-lettered after last delivery",
				"stream", stream, "stream_seq", sequence, "num_delivered", delivered,
				"batch_id", message.Headers().Get("Nats-Msg-Id"), "error", cause)
			continue
		}
		if err := message.NakWithDelay(archiveNakDelay(delivered)); err != nil && !errors.Is(err, jetstream.ErrMsgAlreadyAckd) {
			slog.WarnContext(ctx, "JetStream archive nak failed", "stream", stream, "stream_seq", sequence, "error", err)
		}
	}
}

// archiveNakDelay is 5s * 2^(n-1), capped at 60s, with +/-20% jitter.
func archiveNakDelay(delivered uint64) time.Duration {
	delay := nakMaxDelay
	if delivered < 5 {
		delay = min(nakMaxDelay, nakBaseDelay<<(max(delivered, 1)-1))
	}
	return time.Duration(float64(delay) * (0.8 + 0.4*rand.Float64()))
}

func keepAckDeadline(ctx context.Context, messages []jetstream.Msg, ackWait time.Duration) {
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

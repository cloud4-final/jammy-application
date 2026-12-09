package publish

import (
	"context"
	"time"
)

// Job is the part of Publisher the schedule loop drives.
type Job interface {
	PublishOnce(ctx context.Context, now time.Time) string
	Last() *time.Time
}

// settleDelay keeps a tick away from the minute boundary, where the last
// seconds of the closed minute may not be committed yet (processor flush and
// fetch wait). It is not meant to wait for every late arrival.
const settleDelay = 10 * time.Second

// maxErrorBackoff caps the retry delay after consecutive errors (1s, 2s, 4s, ...).
const maxErrorBackoff = 30 * time.Second

// NextTickDelay returns the time from finished to the next interval boundary
// plus settleDelay after started, never negative.
func NextTickDelay(started, finished time.Time, interval int64) time.Duration {
	s := int64(settleDelay / time.Second)
	next := ((started.Unix()-s)/interval+1)*interval + s
	delay := float64(next) - float64(finished.UnixNano())/1e9
	if delay < 0 {
		return 0
	}
	return time.Duration(delay * float64(time.Second))
}

// Sleep waits for d and returns false when ctx ends first.
func Sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Run publishes on interval boundaries until ctx ends. A publication in
// progress when ctx ends keeps running for at most drain.
func Run(ctx context.Context, job Job, interval int64, drain time.Duration,
	now func() time.Time, sleep func(context.Context, time.Duration) bool) {
	work, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	stopDrain := context.AfterFunc(ctx, func() { time.AfterFunc(drain, cancelWork) })
	defer stopDrain()

	backoff := time.Second
	for ctx.Err() == nil {
		started := now()
		result := job.PublishOnce(work, started)
		finished := now()
		var delay time.Duration
		switch last := job.Last(); {
		case result == "error":
			delay = backoff
			backoff = min(backoff*2, maxErrorBackoff)
		case last != nil && last.Before(LastClosedMinute(finished)):
			delay = 0
		default:
			delay = NextTickDelay(started, finished, interval)
		}
		if result != "error" {
			backoff = time.Second
		}
		if !sleep(ctx, delay) {
			return
		}
	}
}

package publish

import (
	"context"
	"slices"
	"testing"
	"time"
)

type errorJob struct {
	calls  int
	stopAt int
	cancel context.CancelFunc
}

func (j *errorJob) PublishOnce(context.Context, time.Time) string {
	j.calls++
	if j.calls == j.stopAt {
		j.cancel()
	}
	return "error"
}

func (j *errorJob) Last() *time.Time { return nil }

func TestFirstErrorRetriesAfterOneSecond(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	job := &errorJob{cancel: cancel, stopAt: 2}
	var delays []time.Duration
	sleep := func(ctx context.Context, d time.Duration) bool {
		if ctx.Err() != nil {
			return false
		}
		delays = append(delays, d)
		return true
	}
	Run(ctx, job, 60, time.Second, time.Now, sleep)
	if job.calls != 2 || !slices.Equal(delays, []time.Duration{time.Second}) {
		t.Fatalf("calls=%d delays=%v", job.calls, delays)
	}
}

func TestErrorBackoffGrowsAndCapsAtThirtySeconds(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	job := &errorJob{cancel: cancel, stopAt: 9}
	var delays []time.Duration
	sleep := func(ctx context.Context, d time.Duration) bool {
		if ctx.Err() != nil {
			return false
		}
		delays = append(delays, d)
		return true
	}
	Run(ctx, job, 60, time.Second, time.Now, sleep)
	want := []time.Duration{1, 2, 4, 8, 16, 30, 30, 30}
	for i := range want {
		want[i] *= time.Second
	}
	if !slices.Equal(delays, want) {
		t.Fatalf("delays=%v want %v", delays, want)
	}
}

type flakyJob struct {
	results []string
	calls   int
	cancel  context.CancelFunc
}

func (j *flakyJob) PublishOnce(context.Context, time.Time) string {
	result := j.results[j.calls]
	j.calls++
	if j.calls == len(j.results) {
		j.cancel()
	}
	return result
}

func (j *flakyJob) Last() *time.Time { return nil }

func TestErrorBackoffResetsAfterSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	job := &flakyJob{results: []string{"error", "error", "ok", "error", "error"}, cancel: cancel}
	var delays []time.Duration
	sleep := func(ctx context.Context, d time.Duration) bool {
		if ctx.Err() != nil {
			return false
		}
		delays = append(delays, d)
		return true
	}
	Run(ctx, job, 60, time.Second, time.Now, sleep)
	if len(delays) != 4 || delays[0] != time.Second || delays[1] != 2*time.Second ||
		delays[3] != time.Second {
		t.Fatalf("delays=%v", delays)
	}
}

// clockedJob advances a fake clock by the publication duration.
type clockedJob struct {
	*Publisher
	clock    *time.Time
	duration time.Duration
	calls    int
	stopAt   int
	cancel   context.CancelFunc
}

func (j *clockedJob) PublishOnce(ctx context.Context, now time.Time) string {
	result := j.Publisher.PublishOnce(ctx, now)
	*j.clock = j.clock.Add(j.duration)
	j.calls++
	if j.calls == j.stopAt {
		j.cancel()
	}
	return result
}

func TestScheduleAlignsToMinuteBoundariesWithoutSkipping(t *testing.T) {
	for _, tc := range []struct {
		start, duration time.Duration
		delays          []time.Duration
		minuteOffsets   []int
	}{
		{70 * time.Second, 35 * time.Second, []time.Duration{25 * time.Second, 25 * time.Second}, []int{0, 1, 2}},
		{69 * time.Second, 2 * time.Second, []time.Duration{0, 57 * time.Second}, []int{-1, 0, 1}},
		{70 * time.Second, 125 * time.Second, []time.Duration{0, 0}, []int{0, 1, 2}},
	} {
		minute := time.Date(2026, 11, 23, 1, 0, 0, 0, time.UTC)
		clock := minute.Add(tc.start)
		store := newStore()
		counter, _ := newCounter(t)
		ctx, cancel := context.WithCancel(t.Context())
		job := &clockedJob{
			Publisher: New(&fakeDB{rows: tenantRows()[:1]}, store, bucket, "", "portal", counter),
			clock:     &clock, duration: tc.duration, stopAt: len(tc.minuteOffsets), cancel: cancel,
		}
		var delays []time.Duration
		sleep := func(ctx context.Context, d time.Duration) bool {
			if ctx.Err() != nil {
				return false
			}
			delays = append(delays, d)
			clock = clock.Add(d)
			return true
		}
		Run(ctx, job, 60, time.Second, func() time.Time { return clock }, sleep)
		if !slices.Equal(delays, tc.delays) {
			t.Fatalf("start=%s duration=%s delays=%v want %v", tc.start, tc.duration, delays, tc.delays)
		}
		for _, offset := range tc.minuteOffsets {
			key := "portal/team-1/1m/" + suffix(minute.Add(time.Duration(offset)*time.Minute)) + ".json"
			if _, ok := store.objects[key]; !ok {
				t.Fatalf("missing %s in %v", key, store.keys())
			}
		}
	}
}

func TestNextTickDelay(t *testing.T) {
	started := time.Unix(130, 0)
	if got := NextTickDelay(started, started.Add(1500*time.Millisecond), 60); got != 58500*time.Millisecond {
		t.Fatalf("delay=%s", got)
	}
	if got := NextTickDelay(started, started.Add(90*time.Second), 60); got != 0 {
		t.Fatalf("late delay=%s", got)
	}
}

func TestTicksWaitSettleDelayAfterMinute(t *testing.T) {
	at := func(h, m, sec int, ns int) time.Time { return time.Date(2026, 11, 23, h, m, sec, ns, time.UTC) }
	for _, tc := range []struct {
		now  time.Time
		want time.Duration
	}{
		{at(12, 0, 30, 0), 40 * time.Second},
		{at(12, 1, 5, 0), 5 * time.Second},
		{at(12, 1, 10, 5e8), 59500 * time.Millisecond},
	} {
		if got := NextTickDelay(tc.now, tc.now, 60); got != tc.want {
			t.Fatalf("NextTickDelay(%s)=%s want %s", tc.now, got, tc.want)
		}
	}
	for _, tc := range []struct{ now, want time.Time }{
		{at(12, 1, 5, 0), at(11, 59, 0, 0)},
		{at(12, 1, 10, 0), at(12, 0, 0, 0)},
	} {
		if got := LastClosedMinute(tc.now); !got.Equal(tc.want) {
			t.Fatalf("LastClosedMinute(%s)=%s want %s", tc.now, got, tc.want)
		}
	}
}

func TestShutdownFinishesInflightUpload(t *testing.T) {
	store := newStore()
	store.stall = true
	counter, counts := newCounter(t)
	publisher := New(&fakeDB{rows: tenantRows()}, store, bucket, "", "portal", counter)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		Run(ctx, publisher, 60, 5*time.Second, time.Now, Sleep)
	}()
	waitFor(t, func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return len(store.puts) == 2
	})
	cancel()
	select {
	case <-done:
		t.Fatal("Run returned before the in-flight upload finished")
	case <-time.After(100 * time.Millisecond):
	}
	close(store.release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the upload finished")
	}
	if len(store.keys()) != 4 || counts()["ok"] != 1 {
		t.Fatalf("keys=%v counts=%v", store.keys(), counts())
	}
}

func TestShutdownDrainDeadlineBoundsStalledUpload(t *testing.T) {
	store := newStore()
	store.stall = true
	counter, counts := newCounter(t)
	publisher := New(&fakeDB{rows: tenantRows()}, store, bucket, "", "portal", counter)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		Run(ctx, publisher, 60, 100*time.Millisecond, time.Now, Sleep)
	}()
	waitFor(t, func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return len(store.puts) == 2
	})
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run ignored the drain deadline")
	}
	if len(store.objects) != 0 || counts()["error"] != 1 {
		t.Fatalf("objects=%v counts=%v", store.keys(), counts())
	}
}

func waitFor(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

package dispatch

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// fakeLeader records leader writes without PostgreSQL.
type fakeLeader struct {
	mu       sync.Mutex
	gen      int64
	execs    [][]any
	results  []any // pgconn.CommandTag or error, consumed in order
	releases []int64
}

func (l *fakeLeader) Generation() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.gen
}

func (l *fakeLeader) setGeneration(gen int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.gen = gen
}

func (l *fakeLeader) Name() string { return "dispatcher" }

func (l *fakeLeader) IsHeld(context.Context) bool { return l.Generation() != 0 }

func (l *fakeLeader) Tx(_ context.Context, fn func(leader.DB) error) error {
	if l.Generation() == 0 {
		return leader.ErrNotLeader
	}
	return fn(fakeDB{l: l})
}

func (l *fakeLeader) Release(_ context.Context, generation int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.releases = append(l.releases, generation)
	if generation == 0 || generation == l.gen {
		l.gen = 0
	}
}

func (l *fakeLeader) lastExec() []any {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.execs) == 0 {
		return nil
	}
	return l.execs[len(l.execs)-1]
}

func (l *fakeLeader) execCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.execs)
}

func (l *fakeLeader) releaseCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.releases)
}

// fakeDB embeds a nil pgx.Tx: methods it does not override panic.
type fakeDB struct {
	pgx.Tx
	l *fakeLeader
}

func (db fakeDB) Exec(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
	db.l.mu.Lock()
	defer db.l.mu.Unlock()
	db.l.execs = append(db.l.execs, args)
	if len(db.l.results) == 0 {
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}
	result := db.l.results[0]
	db.l.results = db.l.results[1:]
	if err, ok := result.(error); ok {
		return pgconn.CommandTag{}, err
	}
	return result.(pgconn.CommandTag), nil
}

func (fakeDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("fakeDB: Query not supported")
}

func (fakeDB) QueryRow(context.Context, string, ...any) pgx.Row {
	return errRow{}
}

func (fakeDB) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults {
	panic("fakeDB: SendBatch not supported")
}

type errRow struct{}

func (errRow) Scan(...any) error { return errors.New("fakeDB: QueryRow not supported") }

// fakeClock is a settable clock safe for concurrent reads.
type fakeClock struct{ nanos atomic.Int64 }

func newClock(seconds int64) *fakeClock {
	c := &fakeClock{}
	c.nanos.Store(seconds * int64(time.Second))
	return c
}

func (c *fakeClock) Now() time.Time          { return time.Unix(0, c.nanos.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.nanos.Add(int64(d)) }

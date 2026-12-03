// Package leader holds a PostgreSQL session advisory lock and its committed fencing generation.
//
// Every leader write runs on the one connection that holds the lock, serialized by
// a mutex. Losing the connection loses the lock, so writes cannot outlive leadership.
package leader

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const lockNamespace = "jammy.leader_generation"

// ErrNotLeader reports a transaction attempted without the leader lock.
var ErrNotLeader = errors.New("dispatcher does not hold the leader lock")

// DB is a leader transaction. It is a pgx.Tx so control events and ranking
// writes commit in the same transaction as the state change they describe.
type DB = pgx.Tx

type Leader struct {
	pool       *pgxpool.Pool
	name       string
	holder     string
	mu         sync.Mutex // serializes use of conn
	conn       *pgxpool.Conn
	generation atomic.Int64

	beforeClose func() // test hook, runs after unlock and before the connection closes
}

func New(pool *pgxpool.Pool, name, holder string) *Leader {
	return &Leader{pool: pool, name: name, holder: holder}
}

// Name is the leader_generation row this leader increments.
func (l *Leader) Name() string { return l.name }

// Generation returns the held generation, or 0 when not leader.
func (l *Leader) Generation() int64 {
	return l.generation.Load()
}

// TryAcquire returns the current generation when the lock is already held.
// Otherwise it tries the lock once and commits a new generation on success.
func (l *Leader) TryAcquire(ctx context.Context) (int64, bool, error) {
	if l.IsHeld(ctx) {
		return l.Generation(), true, nil
	}
	acquireCtx, cancel := context.WithTimeout(ctx, time.Second)
	conn, err := l.pool.Acquire(acquireCtx)
	cancel()
	if err != nil {
		return 0, false, err
	}
	var generation int64
	err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtext($1), hashtext($2))",
			lockNamespace, l.name).Scan(&locked); err != nil || !locked {
			return err
		}
		return tx.QueryRow(ctx, `
			INSERT INTO jammy.leader_generation (name, generation, holder) VALUES ($1, 1, $2)
			ON CONFLICT (name) DO UPDATE SET
				generation = jammy.leader_generation.generation + 1,
				holder = EXCLUDED.holder,
				acquired_at = now()
			RETURNING generation`, l.name, l.holder).Scan(&generation)
	})
	if err != nil {
		closeConn(conn)
		return 0, false, err
	}
	if generation == 0 {
		conn.Release()
		return 0, false, nil
	}
	l.mu.Lock()
	l.conn = conn
	l.generation.Store(generation)
	l.mu.Unlock()
	return generation, true, nil
}

// IsHeld checks the leader connection and releases leadership if it failed.
func (l *Leader) IsHeld(ctx context.Context) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn == nil {
		return false
	}
	if _, err := l.conn.Exec(ctx, "SELECT 1"); err != nil {
		l.release()
		return false
	}
	return true
}

// Ping reports whether this process is leader and, if so, whether its connection answers.
func (l *Leader) Ping(ctx context.Context) (held, healthy bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn == nil {
		return false, false
	}
	err := pgx.BeginFunc(ctx, l.conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '1s'"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "SELECT 1")
		return err
	})
	if err != nil {
		l.release()
		return true, false
	}
	return true, true
}

// Tx runs fn in one transaction on the leader connection.
func (l *Leader) Tx(ctx context.Context, fn func(DB) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn == nil {
		return ErrNotLeader
	}
	return pgx.BeginFunc(ctx, l.conn, func(tx pgx.Tx) error { return fn(tx) })
}

// Release gives up leadership. generation 0 releases unconditionally.
func (l *Leader) Release(_ context.Context, generation int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if generation == 0 || generation == l.generation.Load() {
		l.release()
	}
}

func (l *Leader) release() {
	conn := l.conn
	l.conn = nil
	l.generation.Store(0)
	if conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _ = conn.Exec(ctx, "SELECT pg_advisory_unlock(hashtext($1), hashtext($2))", lockNamespace, l.name)
	if l.beforeClose != nil {
		l.beforeClose()
	}
	closeConn(conn)
}

// closeConn closes the session so its locks end with it; the pool drops closed connections.
func closeConn(conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = conn.Conn().Close(ctx)
	conn.Release()
}

// Package leasegate rejects new batches at a site that has lost its lease for too long.
//
// The dispatcher records its last successful lease renewal in
// jammy.site_lease_state.renewed_at and keeps that time when it fences writes.
// The gate looks only at the age of that renewal, not at the fenced flag, so a
// short outage pauses database writes (writefence) but keeps ingest open, and a
// long outage closes ingest so senders move to the other site.
package leasegate

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrStale means the site lease has not been renewed within the grace period.
var ErrStale = errors.New("site lease renewal is too old")

// queryTimeout bounds one lease read. Check holds its lock during the read, so
// a stuck database must not stall every request for longer than this.
const queryTimeout = 500 * time.Millisecond

type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

type Gate struct {
	siteID  string
	grace   time.Duration
	db      rowQuerier
	now     func() time.Time
	timeout time.Duration

	mu          sync.Mutex
	checkedAt   time.Time // when the cached result was read
	result      error     // cached result
	confirmedAt time.Time // last time the lease was seen within grace
}

func New(siteID string, grace time.Duration, db rowQuerier) *Gate {
	return &Gate{siteID: siteID, grace: grace, db: db, now: time.Now, timeout: queryTimeout}
}

// Check returns nil when the site may accept batches. It reads the database
// at most once per second. A failed read keeps the site open until grace has
// passed since the last confirmed fresh lease.
func (g *Gate) Check(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	if !g.checkedAt.IsZero() && now.Sub(g.checkedAt) < time.Second {
		return g.result
	}
	g.checkedAt = now
	var age float64
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	err := g.db.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM clock_timestamp() - renewed_at)::float8
		FROM jammy.site_lease_state WHERE site_id = $1`, g.siteID).Scan(&age)
	switch {
	case err == nil && time.Duration(age*float64(time.Second)) < g.grace:
		g.confirmedAt = now
		g.result = nil
	case err == nil || errors.Is(err, pgx.ErrNoRows):
		g.result = ErrStale
	case !g.confirmedAt.IsZero() && now.Sub(g.confirmedAt) < g.grace:
		g.result = nil // temporary read failure inside the grace period
	default:
		g.result = err
	}
	return g.result
}

// Package source reads changed rows of one table below the snapshot frontier.
package source

import (
	"context"
	"fmt"
	"time"

	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/cursor"
	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/tables"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Row is one row version.
type Row struct {
	Xid, Key string
	JSON     []byte
}

// Batch is one read of one table.
type Batch struct {
	Rows     []Row
	Frontier string // pg_snapshot_xmin of the read snapshot
	Xmax     string // pg_snapshot_xmax of the read snapshot, for lag
}

// Next is the cursor after every row of the batch is published.
func (b Batch) Next(limit int) cursor.Cursor {
	if len(b.Rows) < limit {
		return cursor.Cursor{Xid: b.Frontier}
	}
	last := b.Rows[len(b.Rows)-1]
	return cursor.Cursor{Xid: last.Xid, Key: last.Key}
}

// Read returns up to limit rows after c, all written by transactions below the
// frontier of one REPEATABLE READ snapshot.
func Read(ctx context.Context, db *pgxpool.Pool, spec tables.Spec, c cursor.Cursor, limit int, lookback time.Duration) (Batch, error) {
	var b Batch
	err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT pg_snapshot_xmin(s)::text, pg_snapshot_xmax(s)::text
FROM pg_current_snapshot() s`).Scan(&b.Frontier, &b.Xmax); err != nil {
			return err
		}
		args := []any{c.Xid, c.Key, b.Frontier, limit}
		if spec.Lookback {
			args = append(args, fmt.Sprintf("%d seconds", int64(lookback/time.Second)))
		}
		rows, err := tx.Query(ctx, spec.SQL, args...)
		if err != nil {
			return err
		}
		b.Rows, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (Row, error) {
			var row Row
			err := r.Scan(&row.Xid, &row.Key, &row.JSON)
			return row, err
		})
		return err
	})
	return b, err
}

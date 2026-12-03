// Package cursor stores the relay position per source table in
// jammy.evt_relay_cursor.
package cursor

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Cursor is the last (src_xid, key_text) published for one table.
type Cursor struct{ Xid, Key string }

// Frontier returns the oldest xid still running. Every smaller xid has ended.
func Frontier(ctx context.Context, db *pgxpool.Pool) (string, error) {
	var xid string
	err := db.QueryRow(ctx, "SELECT pg_snapshot_xmin(pg_current_snapshot())::text").Scan(&xid)
	return xid, err
}

// Load returns the stored cursor. With no row, it first stores start and an empty key.
func Load(ctx context.Context, db *pgxpool.Pool, relay, table, start string) (Cursor, error) {
	if _, err := db.Exec(ctx, `INSERT INTO jammy.evt_relay_cursor (relay, source_table, last_xid, last_key)
VALUES ($1, $2, $3::xid8, '') ON CONFLICT DO NOTHING`, relay, table, start); err != nil {
		return Cursor{}, err
	}
	var c Cursor
	err := db.QueryRow(ctx, `SELECT last_xid::text, last_key FROM jammy.evt_relay_cursor
WHERE relay = $1 AND source_table = $2`, relay, table).Scan(&c.Xid, &c.Key)
	return c, err
}

// Advance moves the cursor forward. It never moves it back.
func Advance(ctx context.Context, db *pgxpool.Pool, relay, table string, c Cursor) error {
	_, err := db.Exec(ctx, `UPDATE jammy.evt_relay_cursor
SET last_xid = $3::xid8, last_key = $4, updated_at = now()
WHERE relay = $1 AND source_table = $2 AND (last_xid, last_key) < ($3::xid8, $4)`, relay, table, c.Xid, c.Key)
	return err
}

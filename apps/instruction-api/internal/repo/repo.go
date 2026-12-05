// Package repo persists and reads instructions and their command history.
package repo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"github.com/cloud4-final/jammy-application/apps/instruction-api/internal/instruction"
	"github.com/cloud4-final/jammy-application/libs/go/leasefence"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// AcquireTimeout bounds the wait for a pooled connection, as in the Python service.
const AcquireTimeout = 2 * time.Second

// QueryTimeout bounds the whole transaction after a connection is acquired.
const QueryTimeout = 5 * time.Second

var (
	ErrConflict   = errors.New("conflict")
	ErrStaleEpoch = errors.New("stale_epoch")
)

type Receipt struct {
	InstructionID string `json:"instruction_id"`
	Status        string `json:"status"`
	ReceivedAt    string `json:"received_at"`
}

type Command struct {
	CommandID   string  `json:"command_id"`
	AssetID     string  `json:"asset_id"`
	ReductionKW string  `json:"reduction_kw"`
	Status      string  `json:"status"`
	Generation  int64   `json:"generation"`
	Epoch       int64   `json:"epoch"`
	SentAt      *string `json:"sent_at"`
	AckedAt     *string `json:"acked_at"`
}

type Detail struct {
	Receipt
	TargetReductionKW string    `json:"target_reduction_kw"`
	ValidFrom         string    `json:"valid_from"`
	ValidUntil        string    `json:"valid_until"`
	Commands          []Command `json:"commands"`
}

type Repo struct {
	pool   *pgxpool.Pool
	siteID string
	events bool
	fence  *leasefence.Fence
}

// New builds a Repo. With events, each new instruction also writes an
// instruction.received control event. A nil fence leaves writes unfenced.
func New(pool *pgxpool.Pool, siteID string, events bool, fence *leasefence.Fence) *Repo {
	return &Repo{pool: pool, siteID: siteID, events: events, fence: fence}
}

func (r *Repo) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	acquireCtx, cancel := context.WithTimeout(ctx, AcquireTimeout)
	defer cancel()
	return r.pool.Acquire(acquireCtx)
}

// submitSQL inserts the instruction and, when events is true and the row is new,
// its instruction.received control event in the same statement. $11 and $12 are
// the HMAC key ID and the idempotency key, both NULL without an Idempotency-Key.
// A conflict on the instruction ID or on the idempotency key inserts nothing.
const submitSQL = `
	WITH context AS (
		SELECT $1::text AS site_id, $2::boolean AS events, $3::text[] AS routing_keys
	), inserted AS (
		INSERT INTO jammy.instructions (
			instruction_id, body, body_sha256, target_reduction_kw,
			valid_from, valid_until, status, source, lease_epoch,
			idempotency_key_id, idempotency_key
		)
		VALUES ($4, $5, $6, $7::numeric, $8, $9, 'accepted', 'https', $10, $11, $12)
		ON CONFLICT DO NOTHING
		RETURNING *
	), event AS (
		INSERT INTO jammy.control_events (event_type, site_id, instruction_id, epoch, data)
		SELECT 'instruction.received', site_id, instruction_id, lease_epoch,
		       jsonb_build_object(
		           'status', status, 'source', source,
		           'target_reduction_kw', target_reduction_kw::text,
		           'valid_from', jammy.rfc3339_ms(valid_from),
		           'valid_until', jammy.rfc3339_ms(valid_until),
		           'routing_keys', routing_keys, 'body_sha256', body_sha256
		       )
		FROM inserted, context WHERE events
	)
	SELECT instruction_id, status, received_at FROM inserted`

// Submit stores a new instruction. created is false when the same body was already
// stored, or when keyID already stored an instruction under idempotencyKey (at any
// site, because the database is shared by replication): then the receipt is the
// instruction stored first under that key, whatever this body holds. An empty
// idempotencyKey stores no key and keeps the instruction ID and body rules.
// With a write fence it returns leasefence.ErrFenced unless the site holds a fresh
// lease both when the transaction starts and just before it commits.
func (r *Repo) Submit(ctx context.Context, in instruction.Instruction, body []byte, leaseEpoch *int64, keyID, idempotencyKey string) (Receipt, bool, error) {
	digest := sha256.Sum256(body)
	bodyHash := hex.EncodeToString(digest[:])
	var keyIDParam, keyParam *string
	if idempotencyKey != "" {
		keyIDParam, keyParam = &keyID, &idempotencyKey
	}
	conn, err := r.acquire(ctx)
	if err != nil {
		return Receipt{}, false, err
	}
	defer conn.Release()
	ctx, cancel := context.WithTimeout(ctx, QueryTimeout)
	defer cancel()

	var receipt Receipt
	var created bool
	err = r.fence.Transaction(ctx, conn, func(tx pgx.Tx) error {
		if leaseEpoch != nil {
			var epoch int64
			err := tx.QueryRow(ctx,
				`SELECT epoch FROM jammy.site_lease_state WHERE site_id = $1 FOR SHARE`, r.siteID,
			).Scan(&epoch)
			switch {
			case errors.Is(err, pgx.ErrNoRows):
			case err != nil:
				return err
			case *leaseEpoch < epoch:
				return ErrStaleEpoch
			}
		}

		var receivedAt time.Time
		err := tx.QueryRow(ctx, submitSQL,
			r.siteID, r.events, in.RoutingKeys,
			in.ID, body, bodyHash, in.TargetKW, in.ValidFrom, in.ValidUntil, leaseEpoch, keyIDParam, keyParam,
		).Scan(&receipt.InstructionID, &receipt.Status, &receivedAt)
		if err == nil {
			receipt.ReceivedAt = Isoformat(receivedAt)
			created = true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		if keyParam != nil {
			err = tx.QueryRow(ctx, `
				SELECT instruction_id, status, received_at
				FROM jammy.instructions WHERE idempotency_key_id = $1 AND idempotency_key = $2`,
				keyID, idempotencyKey,
			).Scan(&receipt.InstructionID, &receipt.Status, &receivedAt)
			if err == nil {
				receipt.ReceivedAt = Isoformat(receivedAt)
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}

		var storedHash string
		err = tx.QueryRow(ctx, `
			SELECT instruction_id, status, received_at, body_sha256
			FROM jammy.instructions WHERE instruction_id = $1`, in.ID,
		).Scan(&receipt.InstructionID, &receipt.Status, &receivedAt, &storedHash)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && storedHash != bodyHash) {
			return ErrConflict
		}
		if err != nil {
			return err
		}
		receipt.ReceivedAt = Isoformat(receivedAt)
		return nil
	})
	if err != nil {
		return Receipt{}, false, err
	}
	return receipt, created, nil
}

// Detail reads an instruction and its commands from one snapshot. It returns nil when not found.
func (r *Repo) Detail(ctx context.Context, id string) (*Detail, error) {
	conn, err := r.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	ctx, cancel := context.WithTimeout(ctx, QueryTimeout)
	defer cancel()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	var detail Detail
	var receivedAt, validFrom, validUntil time.Time
	err = tx.QueryRow(ctx, `
		SELECT instruction_id, status, received_at, target_reduction_kw::text, valid_from, valid_until
		FROM jammy.instructions WHERE instruction_id = $1`, id,
	).Scan(&detail.InstructionID, &detail.Status, &receivedAt, &detail.TargetReductionKW, &validFrom, &validUntil)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	detail.ReceivedAt = Isoformat(receivedAt)
	detail.ValidFrom = Isoformat(validFrom)
	detail.ValidUntil = Isoformat(validUntil)

	rows, err := tx.Query(ctx, `
		SELECT command_id::text, asset_id, reduction_kw::text, status, generation, epoch, sent_at, acked_at
		FROM jammy.commands WHERE instruction_id = $1 ORDER BY asset_id`, id)
	if err != nil {
		return nil, err
	}
	detail.Commands = []Command{}
	for rows.Next() {
		var command Command
		var sentAt, ackedAt *time.Time
		if err := rows.Scan(&command.CommandID, &command.AssetID, &command.ReductionKW, &command.Status,
			&command.Generation, &command.Epoch, &sentAt, &ackedAt); err != nil {
			rows.Close()
			return nil, err
		}
		command.SentAt, command.AckedAt = optionalIsoformat(sentAt), optionalIsoformat(ackedAt)
		detail.Commands = append(detail.Commands, command)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &detail, tx.Commit(ctx)
}

// Ping runs the readiness query on one connection with a one-second statement timeout.
func (r *Repo) Ping(ctx context.Context) bool {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '1s'"); err != nil {
		return false
	}
	if _, err := tx.Exec(ctx, "SELECT 1"); err != nil {
		return false
	}
	return tx.Commit(ctx) == nil
}

// Isoformat matches Python datetime.isoformat() for a UTC time.
func Isoformat(t time.Time) string {
	t = t.UTC().Truncate(time.Microsecond)
	if t.Nanosecond() == 0 {
		return t.Format("2006-01-02T15:04:05+00:00")
	}
	return t.Format("2006-01-02T15:04:05.000000+00:00")
}

func optionalIsoformat(t *time.Time) *string {
	if t == nil {
		return nil
	}
	value := Isoformat(*t)
	return &value
}

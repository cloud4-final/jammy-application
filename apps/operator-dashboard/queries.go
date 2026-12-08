package main

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

var errStoredInstruction = errors.New("invalid stored instruction")

type row map[string]any

// Keep timestamp precision, decimal strings and UUIDs identical to the Python
// encoder. JSONB remains raw JSON to preserve numeric values in incidents.
func (r row) MarshalJSON() ([]byte, error) {
	if r == nil {
		return []byte("null"), nil
	}
	result := make(map[string]any, len(r))
	for key, value := range r {
		switch v := value.(type) {
		case time.Time:
			layout := "2006-01-02T15:04:05Z"
			if v.Nanosecond() != 0 {
				layout = "2006-01-02T15:04:05.000000Z"
			}
			value = v.UTC().Format(layout)
		case pgtype.Numeric:
			value = formatDecimal(v)
		case [16]byte:
			value = uuid.UUID(v).String()
		}
		result[key] = value
	}
	return json.Marshal(result)
}

func formatDecimal(v pgtype.Numeric) string {
	if v.NaN {
		return "NaN"
	}
	if v.InfinityModifier == pgtype.Infinity {
		return "Infinity"
	}
	if v.InfinityModifier == pgtype.NegativeInfinity {
		return "-Infinity"
	}
	milli := new(big.Int).Abs(v.Int)
	shift := int64(v.Exp) + 3
	if shift >= 0 {
		milli.Mul(milli, new(big.Int).Exp(big.NewInt(10), big.NewInt(shift), nil))
	} else {
		scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(-shift), nil)
		remainder := new(big.Int)
		milli.QuoRem(milli, scale, remainder)
		tie := remainder.Lsh(remainder, 1).Cmp(scale)
		if tie > 0 || (tie == 0 && milli.Bit(0) == 1) {
			milli.Add(milli, big.NewInt(1))
		}
	}
	digits := milli.String()
	if len(digits) < 4 {
		digits = strings.Repeat("0", 4-len(digits)) + digits
	}
	sign := ""
	if v.Int.Sign() < 0 {
		sign = "-"
	}
	point := len(digits) - 3
	return sign + digits[:point] + "." + digits[point:]
}

func readSnapshot(ctx context.Context, pool *pgxpool.Pool, query func(pgx.Tx) (any, error)) (any, error) {
	acquiring, cancel := context.WithTimeout(ctx, 2*time.Second)
	conn, err := pool.Acquire(acquiring)
	cancel()
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	result, err := query(tx)
	if err != nil {
		return nil, err
	}
	return result, tx.Commit(ctx)
}

func collectRow(cursor pgx.CollectableRow) (row, error) {
	fields := cursor.FieldDescriptions()
	values := make([]any, len(fields))
	dest := make([]any, len(fields))
	details := make([]json.RawMessage, len(fields))
	for i, field := range fields {
		dest[i] = &values[i]
		if field.DataTypeOID == pgtype.JSONBOID {
			dest[i] = &details[i]
		}
	}
	if err := cursor.Scan(dest...); err != nil {
		return nil, err
	}
	result := make(row, len(fields))
	for i, field := range fields {
		if field.DataTypeOID == pgtype.JSONBOID {
			result[field.Name] = details[i]
		} else {
			result[field.Name] = values[i]
		}
	}
	return result, nil
}

func fetch(ctx context.Context, tx pgx.Tx, sql string, args ...any) ([]row, error) {
	cursor, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(cursor, collectRow)
}

func fetchOne(ctx context.Context, tx pgx.Tx, sql string, args ...any) (row, error) {
	cursor, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	result, err := pgx.CollectOneRow(cursor, collectRow)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return result, err
}

func groupedCounts(ctx context.Context, tx pgx.Tx, sql, label string, keys ...string) (map[string]int64, error) {
	rows, err := fetch(ctx, tx, sql)
	if err != nil {
		return nil, err
	}
	counts := make(map[string]int64, len(keys))
	for _, key := range keys {
		counts[key] = 0
	}
	for _, r := range rows {
		counts[r[label].(string)] = r["count"].(int64)
	}
	return counts, nil
}

func overview(ctx context.Context, pool *pgxpool.Pool, maxAge int64) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		result, err := fetchOne(ctx, tx, overviewSQL, float64(maxAge))
		if err != nil {
			return nil, err
		}
		counts, err := fetchOne(ctx, tx, rankingCountsSQL)
		if err != nil {
			return nil, err
		}
		result["normal_count"], result["abnormal_count"] = counts["normal_count"], counts["abnormal_count"]
		result["abnormal_counts"], err = groupedCounts(ctx, tx, abnormalCountsSQL, "reason",
			"no_telemetry", "over_capacity", "drop", "command_failed")
		if err != nil {
			return nil, err
		}
		result["instruction_counts"], err = groupedCounts(ctx, tx, instructionCountsSQL, "status",
			"accepted", "dispatching", "dispatched", "partially_dispatched", "expired")
		return result, err
	})
}

func instructions(ctx context.Context, pool *pgxpool.Pool, limit int) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		return fetch(ctx, tx, instructionColumns+`ORDER BY i.received_at DESC, i.instruction_id COLLATE "C" LIMIT $1`, limit)
	})
}

func instructionDetail(ctx context.Context, pool *pgxpool.Pool, id string) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		result, err := fetchOne(ctx, tx, instructionColumns+"WHERE i.instruction_id = $1", id)
		if err != nil || result == nil {
			return nil, err
		}
		result["commands"], err = fetch(ctx, tx, instructionCommandsSQL, id)
		if err != nil {
			return nil, err
		}
		result["allocation_exclusions"], err = fetch(ctx, tx, exclusionsSQL, id)
		return result, err
	})
}

func ranking(ctx context.Context, pool *pgxpool.Pool, maxAge int64) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		return fetch(ctx, tx, rankingColumns+`ORDER BY r.rank_order NULLS LAST, r.asset_id COLLATE "C"`, float64(maxAge))
	})
}

func anomalies(ctx context.Context, pool *pgxpool.Pool, minutes int) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		return fetch(ctx, tx, anomaliesSQL, minutes)
	})
}

func plantDetail(ctx context.Context, pool *pgxpool.Pool, assetID string, instructionID *string, maxAge, grace int64) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		plant, err := fetchOne(ctx, tx, plantSQL, float64(maxAge), assetID)
		if err != nil || plant == nil {
			return nil, err
		}
		plant["ranking"], err = fetchOne(ctx, tx, rankingColumns+"WHERE r.asset_id = $2", float64(maxAge), assetID)
		if err != nil {
			return nil, err
		}
		plant["commands"], err = fetch(ctx, tx, plantCommandsSQL, assetID)
		if err != nil {
			return nil, err
		}
		plant["measurement"], plant["reason"] = nil, nil
		if instructionID == nil {
			plant["series"], err = fetch(ctx, tx,
				seriesSQL+"AND minute BETWEEN now() - interval '60 minutes' AND now() ORDER BY minute", assetID)
			return plant, err
		}
		selected, err := fetchOne(ctx, tx, selectedInstructionSQL, float64(grace), assetID, *instructionID)
		if err != nil || selected == nil {
			return nil, err
		}
		plant["reason"], err = allocationReason(selected, assetID)
		if err != nil {
			return nil, err
		}
		plant["measurement"], err = fetchOne(ctx, tx, measurementSQL,
			selected["start_minute"], selected["observed_at"], selected["instruction_id"], assetID, selected["valid_until"])
		if err != nil {
			return nil, err
		}
		plant["series"], err = fetch(ctx, tx, seriesSQL+`
			AND minute BETWEEN $2::timestamptz - interval '10 minutes'
			               AND least($3::timestamptz + interval '10 minutes', now()) ORDER BY minute`,
			assetID, selected["start_minute"], selected["valid_until"])
		return plant, err
	})
}

func allocationReason(selected row, assetID string) (map[string]any, error) {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(selected["body"].([]byte), &body); err != nil || body == nil {
		return nil, errStoredInstruction
	}
	var routingKeys []string
	if raw, present := body["routing_keys"]; present {
		if err := json.Unmarshal(raw, &routingKeys); err != nil {
			return nil, errStoredInstruction
		}
	}
	var code any
	switch reasons, _ := selected["reasons"].([]any); {
	case routingKeys != nil && !slices.Contains(routingKeys, assetID):
		code = "not_targeted"
	case len(reasons) != 0:
		return map[string]any{"code": "excluded", "reasons": reasons}, nil
	case selected["status"] == "accepted":
		code = "awaiting_allocation"
	case selected["command_status"] == nil:
		code = "no_allocation"
		if selected["allocation_mode"] == "ranking" {
			code = "not_reached"
		}
	case selected["command_status"] != "acked":
		code = selected["command_status"]
	case selected["verdict"] == nil || selected["verdict"] == "":
		code = "awaiting_compliance"
	default:
		code = selected["verdict"]
	}
	return map[string]any{"code": code}, nil
}

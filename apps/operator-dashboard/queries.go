package main

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

var errStoredInstruction = errors.New("invalid stored instruction")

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

func fetch[T any](ctx context.Context, tx pgx.Tx, sql string, args ...any) ([]T, error) {
	cursor, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(cursor, pgx.RowToStructByName[T])
}

func fetchOne[T any](ctx context.Context, tx pgx.Tx, sql string, args ...any) (*T, error) {
	cursor, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	result, err := pgx.CollectOneRow(cursor, pgx.RowToAddrOfStructByName[T])
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return result, err
}

type groupCount struct {
	Label string
	Count int64
}

func groupedCounts(ctx context.Context, tx pgx.Tx, sql string, keys ...string) (map[string]int64, error) {
	cursor, err := tx.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	rows, err := pgx.CollectRows(cursor, pgx.RowToStructByPos[groupCount])
	if err != nil {
		return nil, err
	}
	counts := make(map[string]int64, len(keys))
	for _, key := range keys {
		counts[key] = 0
	}
	for _, r := range rows {
		counts[r.Label] = r.Count
	}
	return counts, nil
}

func overview(ctx context.Context, pool *pgxpool.Pool, maxAge int64) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		var result Overview
		if err := tx.QueryRow(ctx, overviewSQL, float64(maxAge)).Scan(&result.TotalPowerKW, &result.PlantCount, &result.BasisAsOf); err != nil {
			return nil, err
		}
		if err := tx.QueryRow(ctx, rankingCountsSQL).Scan(&result.NormalCount, &result.AbnormalCount); err != nil {
			return nil, err
		}
		var err error
		result.AbnormalCounts, err = groupedCounts(ctx, tx, abnormalCountsSQL,
			"no_telemetry", "over_capacity", "drop", "command_failed")
		if err != nil {
			return nil, err
		}
		result.InstructionCounts, err = groupedCounts(ctx, tx, instructionCountsSQL,
			"accepted", "dispatching", "dispatched", "partially_dispatched", "expired")
		return result, err
	})
}

func instructions(ctx context.Context, pool *pgxpool.Pool, limit int) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		return fetch[InstructionRow](ctx, tx, instructionColumns+`ORDER BY i.received_at DESC, i.instruction_id COLLATE "C" LIMIT $1`, limit)
	})
}

func instructionDetail(ctx context.Context, pool *pgxpool.Pool, id string) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		result, err := fetchOne[InstructionDetail](ctx, tx, instructionColumns+"WHERE i.instruction_id = $1", id)
		if err != nil || result == nil {
			return nil, err
		}
		result.Commands, err = fetch[InstructionCommand](ctx, tx, instructionCommandsSQL, id)
		if err != nil {
			return nil, err
		}
		result.AllocationExclusions, err = fetch[Exclusion](ctx, tx, exclusionsSQL, id)
		return result, err
	})
}

func ranking(ctx context.Context, pool *pgxpool.Pool, maxAge int64) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		return fetch[RankingRow](ctx, tx, rankingColumns+`ORDER BY r.rank_order NULLS LAST, r.asset_id COLLATE "C"`, float64(maxAge))
	})
}

func anomalies(ctx context.Context, pool *pgxpool.Pool, minutes int) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		return fetch[Anomaly](ctx, tx, anomaliesSQL, minutes)
	})
}

func plantDetail(ctx context.Context, pool *pgxpool.Pool, assetID string, instructionID *string, maxAge, grace int64) (any, error) {
	return readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
		plant, err := fetchOne[PlantDetail](ctx, tx, plantSQL, float64(maxAge), assetID)
		if err != nil || plant == nil {
			return nil, err
		}
		plant.Ranking, err = fetchOne[RankingRow](ctx, tx, rankingColumns+"WHERE r.asset_id = $2", float64(maxAge), assetID)
		if err != nil {
			return nil, err
		}
		plant.Commands, err = fetch[PlantCommand](ctx, tx, plantCommandsSQL, assetID)
		if err != nil {
			return nil, err
		}
		if instructionID == nil {
			plant.Series, err = fetch[SeriesPoint](ctx, tx,
				seriesSQL+"AND minute BETWEEN now() - interval '60 minutes' AND now() ORDER BY minute", assetID)
			return plant, err
		}
		selected, err := fetchOne[selectedInstruction](ctx, tx, selectedInstructionSQL, float64(grace), assetID, *instructionID)
		if err != nil || selected == nil {
			return nil, err
		}
		plant.Reason, err = allocationReason(selected, assetID)
		if err != nil {
			return nil, err
		}
		plant.Measurement, err = fetchOne[Measurement](ctx, tx, measurementSQL,
			selected.StartMinute, selected.ObservedAt, selected.InstructionID, assetID, selected.ValidUntil)
		if err != nil {
			return nil, err
		}
		plant.Series, err = fetch[SeriesPoint](ctx, tx, seriesSQL+`
			AND minute BETWEEN $2::timestamptz - interval '10 minutes'
			               AND least($3::timestamptz + interval '10 minutes', now()) ORDER BY minute`,
			assetID, selected.StartMinute, selected.ValidUntil)
		return plant, err
	})
}

func allocationReason(selected *selectedInstruction, assetID string) (*AllocationReason, error) {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(selected.Body, &body); err != nil || body == nil {
		return nil, errStoredInstruction
	}
	var routingKeys []string
	if raw, present := body["routing_keys"]; present {
		if err := json.Unmarshal(raw, &routingKeys); err != nil {
			return nil, errStoredInstruction
		}
	}
	var code string
	switch {
	case routingKeys != nil && !slices.Contains(routingKeys, assetID):
		code = "not_targeted"
	case len(selected.Reasons) != 0:
		return &AllocationReason{Code: "excluded", Reasons: selected.Reasons}, nil
	case selected.Status == "accepted":
		code = "awaiting_allocation"
	case selected.CommandStatus == nil:
		code = "no_allocation"
		if selected.AllocationMode != nil && *selected.AllocationMode == "ranking" {
			code = "not_reached"
		}
	case *selected.CommandStatus != "acked":
		code = *selected.CommandStatus
	case selected.Verdict == nil || *selected.Verdict == "":
		code = "awaiting_compliance"
	default:
		code = *selected.Verdict
	}
	return &AllocationReason{Code: code}, nil
}

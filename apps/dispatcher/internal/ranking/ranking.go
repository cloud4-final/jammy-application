// Package ranking refreshes the solar curtailment ranking and allocates a
// target reduction in rank order. It ports apps/dispatcher ranking.py and the
// ranking branch of commands.py (_allocate_ranked, allocate_ranked) 1:1.
//
// Contract for the dispatcher core (WS6a):
//
//	a := ranking.New(ranking.Config{Mode: "ranking", AbnormalLookback: lookback,
//		StateMaxAge: allocationMaxAge, Events: controlEventsEnabled, SiteID: siteID})
//	res, excl, err := a.Allocate(ctx, tx, ranking.Input{...}) // inside the claim transaction
//	rows, err := a.Refresh(ctx, tx, generation, epoch)         // periodic refresh
//
// The ranking is derived from jammy.commands acks on every refresh, so there is
// no separate after-ack step: the next Refresh or Allocate picks up new acks
// and writes ranking.updated (when Events is set) only if rows changed.
package ranking

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// MaxFutureSeconds matches the ingest gate's default allowance for producer clock skew.
const MaxFutureSeconds = 300

// ModeRanking is the ALLOCATION_MODE value that enables ranking.
const ModeRanking = "ranking"

// ReasonActiveCurtailment marks an asset currently curtailed by another active instruction.
const ReasonActiveCurtailment = "active_curtailment"

type Config struct {
	// Mode is ALLOCATION_MODE. Refresh does nothing unless it is ModeRanking.
	Mode string
	// AbnormalLookback is RANKING_ABNORMAL_LOOKBACK.
	AbnormalLookback time.Duration
	// StateMaxAge is ALLOCATION_STATE_MAX_AGE.
	StateMaxAge time.Duration
	// Events is CONTROL_EVENTS_ENABLED: write ranking.updated in the same statement.
	Events bool
	SiteID string
}

type Allocator struct {
	cfg Config
}

func New(cfg Config) *Allocator {
	return &Allocator{cfg: cfg}
}

// Row is one ranked solar asset. RankOrder is nil for abnormal assets, whose
// Power is 0.
type Row struct {
	AssetID   string
	RankOrder *int
	Abnormal  []string
	Power     float64
}

// Input describes the instruction to allocate.
type Input struct {
	InstructionID string
	// TargetMilli is target_reduction_kw in integer milli-kilowatts.
	TargetMilli int64
	// RoutingKeys limits allocation to these assets; nil means every asset.
	// An empty non-nil slice selects no asset (Python: routing_keys == []).
	RoutingKeys []string
	Generation  int64
	Epoch       int64
}

// Result maps every selected normal asset to its share in milli-kilowatts
// (zero shares included) and the status that share implies.
type Result struct {
	Allocations        map[string]int64
	Status             string
	HasActiveExclusion bool
}

type Exclusion struct {
	AssetID string
	Reasons []string
}

const refreshSQL = `
        WITH settings AS (
            SELECT now() - make_interval(secs => $1) AS state_cutoff,
                   now() - make_interval(secs => $2) AS abnormal_cutoff,
                   now() + make_interval(secs => $3) AS future_cutoff
        ), acked AS (
            SELECT asset_id, instruction_id, reduction_kw, acked_at,
                   min(acked_at) OVER (PARTITION BY instruction_id) AS round_at
            FROM jammy.commands
            WHERE status = 'acked'
        ), history AS (
            SELECT DISTINCT ON (asset_id) asset_id, round_at, instruction_id,
                   sum(reduction_kw) OVER (PARTITION BY asset_id) AS total_kw,
                   max(acked_at) OVER (PARTITION BY asset_id) AS last_acked_at
            FROM acked
            ORDER BY asset_id, round_at DESC NULLS LAST, instruction_id COLLATE "C" DESC
        ), latest_sent AS (
            SELECT DISTINCT ON (asset_id) asset_id, sent_at, status
            FROM jammy.commands
            WHERE sent_at IS NOT NULL
            ORDER BY asset_id, sent_at DESC, instruction_id COLLATE "C" DESC
        ), assessed AS (
            SELECT a.asset_id, greatest(s.primary_value, 0) AS power,
                   coalesce(h.total_kw, 0) AS cumulative_reduction_kw,
                   h.round_at AS last_curtailed_round_at, h.last_acked_at,
                   h.instruction_id,
                   array_remove(ARRAY[
                       CASE WHEN s.event_time IS NULL OR s.event_time < cfg.state_cutoff
                                 OR s.event_time > cfg.future_cutoff THEN 'no_telemetry' END,
                       CASE WHEN EXISTS (
                           SELECT 1 FROM jammy.incidents AS inc
                           WHERE inc.routing_key = a.asset_id AND inc.profile = 'solar'
                             AND inc.kind = 'over_capacity' AND inc.window_end > cfg.abnormal_cutoff
                       ) THEN 'over_capacity' END,
                       CASE WHEN EXISTS (
                           SELECT 1 FROM jammy.incidents AS inc
                           WHERE inc.routing_key = a.asset_id AND inc.profile = 'solar'
                             AND inc.kind = 'drop' AND inc.window_end > cfg.abnormal_cutoff
                             AND NOT EXISTS (
                                 SELECT 1
                                 FROM jammy.commands AS c
                                 JOIN jammy.instructions AS i USING (instruction_id)
                                 WHERE c.asset_id = a.asset_id AND c.status = 'acked'
                                   AND c.sent_at IS NOT NULL
                                   AND greatest(i.valid_from, c.sent_at) < i.valid_until
                                   AND inc.window_start < i.valid_until
                                   AND inc.window_end > greatest(i.valid_from, c.sent_at)
                             )
                       ) THEN 'drop' END,
                       CASE WHEN sent.sent_at > cfg.abnormal_cutoff
                                 AND sent.status IN ('timeout', 'error') THEN 'command_failed' END
                   ], NULL) AS abnormal
            FROM jammy.assets AS a
            CROSS JOIN settings AS cfg
            LEFT JOIN jammy.latest_state AS s
                ON s.routing_key = a.asset_id AND s.profile = 'solar'
            LEFT JOIN history AS h ON h.asset_id = a.asset_id
            LEFT JOIN latest_sent AS sent ON sent.asset_id = a.asset_id
            WHERE a.profile = 'solar'
        ), ranked AS (
            SELECT *, CASE WHEN cardinality(abnormal) = 0 THEN row_number() OVER (
                ORDER BY cardinality(abnormal) > 0,
                         last_curtailed_round_at NULLS FIRST, instruction_id COLLATE "C",
                         cumulative_reduction_kw, asset_id COLLATE "C"
            ) END AS rank_order
            FROM assessed
        ), upserted AS (
            INSERT INTO jammy.curtailment_ranking AS existing (
                asset_id, rank_order, cumulative_reduction_kw, last_curtailed_round_at,
                last_acked_at, abnormal
            )
            SELECT asset_id, rank_order, cumulative_reduction_kw, last_curtailed_round_at,
                   last_acked_at, abnormal
            FROM ranked
            ON CONFLICT (asset_id) DO UPDATE SET
                rank_order = EXCLUDED.rank_order,
                cumulative_reduction_kw = EXCLUDED.cumulative_reduction_kw,
                last_curtailed_round_at = EXCLUDED.last_curtailed_round_at,
                last_acked_at = EXCLUDED.last_acked_at,
                abnormal = EXCLUDED.abnormal,
                updated_at = now()
            WHERE (existing.rank_order, existing.cumulative_reduction_kw,
                   existing.last_curtailed_round_at, existing.last_acked_at, existing.abnormal)
                IS DISTINCT FROM
                  (EXCLUDED.rank_order, EXCLUDED.cumulative_reduction_kw,
                   EXCLUDED.last_curtailed_round_at, EXCLUDED.last_acked_at, EXCLUDED.abnormal)
            RETURNING asset_id
        ), removed AS (
            DELETE FROM jammy.curtailment_ranking AS existing
            WHERE NOT EXISTS (SELECT 1 FROM ranked WHERE asset_id = existing.asset_id)
            RETURNING asset_id
        ), event AS (
            INSERT INTO jammy.control_events (event_type, site_id, generation, epoch, data)
            SELECT 'ranking.updated', $4, $5, $6, jsonb_build_object('rows', coalesce((
                SELECT jsonb_agg(jsonb_build_object(
                    'asset_id', asset_id, 'rank_order', rank_order,
                    'cumulative_reduction_kw', round(cumulative_reduction_kw, 3)::text,
                    'last_curtailed_round_at', jammy.rfc3339_ms(last_curtailed_round_at),
                    'last_acked_at', jammy.rfc3339_ms(last_acked_at),
                    'abnormal', abnormal
                ) ORDER BY rank_order NULLS LAST, asset_id COLLATE "C")
                FROM ranked
            ), '[]'))
            WHERE $7 AND (EXISTS (SELECT 1 FROM upserted) OR EXISTS (SELECT 1 FROM removed))
        )
        SELECT asset_id, rank_order, abnormal,
               CASE WHEN rank_order IS NOT NULL THEN power ELSE 0 END AS power
        FROM ranked
        ORDER BY rank_order NULLS LAST, asset_id COLLATE "C"
`

// Refresh recomputes jammy.curtailment_ranking and returns the ranked rows.
// It returns nil without touching the database unless Mode is ModeRanking.
func (a *Allocator) Refresh(ctx context.Context, tx pgx.Tx, generation, epoch int64) ([]Row, error) {
	if a.cfg.Mode != ModeRanking {
		return nil, nil
	}
	return a.refresh(ctx, tx, generation, epoch)
}

func (a *Allocator) refresh(ctx context.Context, tx pgx.Tx, generation, epoch int64) ([]Row, error) {
	rows, err := tx.Query(ctx, refreshSQL,
		a.cfg.StateMaxAge.Seconds(), a.cfg.AbnormalLookback.Seconds(), float64(MaxFutureSeconds),
		a.cfg.SiteID, generation, epoch, a.cfg.Events)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Row, error) {
		var r Row
		err := row.Scan(&r.AssetID, &r.RankOrder, &r.Abnormal, &r.Power)
		return r, err
	})
}

// Allocate refreshes the ranking in tx, records excluded selected assets in
// jammy.allocation_exclusions and splits TargetMilli greedily in rank order.
func (a *Allocator) Allocate(ctx context.Context, tx pgx.Tx, in Input) (Result, []Exclusion, error) {
	rows, err := a.refresh(ctx, tx, in.Generation, in.Epoch)
	if err != nil {
		return Result{}, nil, err
	}
	active, err := activeCurtailedAssets(ctx, tx, in.InstructionID)
	if err != nil {
		return Result{}, nil, err
	}
	var selected map[string]bool
	if in.RoutingKeys != nil {
		selected = make(map[string]bool, len(in.RoutingKeys))
		for _, key := range in.RoutingKeys {
			selected[key] = true
		}
	}
	var ranked []Row
	var exclusions []Exclusion
	hasActiveExclusion := false
	for _, row := range rows {
		if selected != nil && !selected[row.AssetID] {
			continue
		}
		reasons := slices.Clone(row.Abnormal)
		if active[row.AssetID] {
			reasons = append(reasons, ReasonActiveCurtailment)
			hasActiveExclusion = true
		}
		if len(reasons) > 0 {
			exclusions = append(exclusions, Exclusion{AssetID: row.AssetID, Reasons: reasons})
		} else {
			ranked = append(ranked, row)
		}
	}
	if _, err := tx.Exec(ctx, "DELETE FROM jammy.allocation_exclusions WHERE instruction_id = $1", in.InstructionID); err != nil {
		return Result{}, nil, err
	}
	if len(exclusions) > 0 {
		batch := &pgx.Batch{}
		for _, e := range exclusions {
			batch.Queue(`
            INSERT INTO jammy.allocation_exclusions (instruction_id, asset_id, reasons)
            VALUES ($1, $2, $3)
            ON CONFLICT (instruction_id, asset_id) DO UPDATE SET reasons = EXCLUDED.reasons
            `, in.InstructionID, e.AssetID, e.Reasons)
		}
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return Result{}, nil, err
		}
	}
	res := allocateRanked(in.TargetMilli, ranked)
	res.HasActiveExclusion = hasActiveExclusion
	return res, exclusions, nil
}

func activeCurtailedAssets(ctx context.Context, tx pgx.Tx, instructionID string) (map[string]bool, error) {
	rows, err := tx.Query(ctx, `
		SELECT DISTINCT c.asset_id
		FROM jammy.commands AS c
		JOIN jammy.instructions AS i USING (instruction_id)
		WHERE c.instruction_id <> $1
		  AND c.status IN ('pending', 'acked')
		  AND i.status IN ('dispatching', 'dispatched', 'partially_dispatched')
		  AND i.valid_until > now()`, instructionID)
	if err != nil {
		return nil, err
	}
	assets, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(assets))
	for _, id := range assets {
		out[id] = true
	}
	return out, nil
}

// allocateRanked ports allocate.py allocate_ranked: take each asset's power in
// rank order until the target is met.
func allocateRanked(targetMilli int64, ranked []Row) Result {
	remaining := targetMilli
	out := make(map[string]int64, len(ranked))
	for _, row := range ranked {
		take := min(milli(row.Power), remaining)
		out[row.AssetID] = take
		remaining -= take
	}
	status := "dispatched"
	if remaining != 0 {
		status = "partially_dispatched"
	}
	return Result{Allocations: out, Status: status}
}

// milli matches Python int(max(Decimal(str(power)), 0) * 1000): the shortest
// decimal form of power, truncated toward zero at milli-kilowatts.
func milli(power float64) int64 {
	if power <= 0 {
		return 0
	}
	whole, frac, _ := strings.Cut(strconv.FormatFloat(power, 'f', -1, 64), ".")
	frac = (frac + "000")[:3]
	value, err := strconv.ParseInt(whole+frac, 10, 64)
	if err != nil {
		return 0
	}
	return value
}

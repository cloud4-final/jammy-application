// Package compliance compares the prescribed complete minute buckets for dispatched commands.
package compliance

import (
	"context"
	"errors"
	"regexp"
	"strings"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/jackc/pgx/v5"
)

var tolerancePattern = regexp.MustCompile(`^(0|[1-9][0-9]*)(\.[0-9]+)?$`)

// ParseTolerance validates a decimal ratio in (0, 1] and keeps its exact text for SQL numeric.
func ParseTolerance(value string) (string, error) {
	whole, frac, _ := strings.Cut(value, ".")
	zeroFrac := strings.Trim(frac, "0") == ""
	if !tolerancePattern.MatchString(value) || (whole == "0" && zeroFrac) || (whole != "0" && (whole != "1" || !zeroFrac)) {
		return "", errors.New("invalid COMPLIANCE_TOLERANCE")
	}
	return value, nil
}

// Verdicts counts the verdicts one Check recorded.
type Verdicts struct{ Met, NotMet, NoData int64 }

// Check records a verdict for each sent command whose observation window has closed
// and returns how many it recorded per verdict.
func Check(ctx context.Context, tx leader.DB, graceSeconds int64, tolerance string) (Verdicts, error) {
	var counts Verdicts
	rows, err := tx.Query(ctx, `
		WITH grace AS (
			SELECT i.instruction_id, i.valid_until,
			       date_trunc('minute', i.valid_from, 'UTC') - interval '1 minute' AS baseline,
			       i.valid_from + make_interval(secs => $1) AS grace_end
			FROM jammy.instructions i
			WHERE i.status IN ('dispatched', 'partially_dispatched', 'expired')
		),
		windows AS (
			SELECT *, date_trunc('minute', grace_end, 'UTC') +
				CASE WHEN grace_end = date_trunc('minute', grace_end, 'UTC')
				     THEN interval '0' ELSE interval '1 minute' END AS observed
			FROM grace
		),
		reductions AS (
			SELECT w.instruction_id, c.asset_id, c.reduction_kw AS expected,
				CASE WHEN a.count > 0 AND b.count > 0 THEN
					greatest(0, a.sum::numeric / a.count - b.sum::numeric / b.count)
				END AS reduction
			FROM windows w
			JOIN jammy.commands c USING (instruction_id)
			LEFT JOIN jammy.summary_1m a
				ON a.profile = 'solar' AND a.routing_key = c.asset_id AND a.minute = w.baseline
			LEFT JOIN jammy.summary_1m b
				ON b.profile = 'solar' AND b.routing_key = c.asset_id AND b.minute = w.observed
				AND w.observed + interval '1 minute' <= w.valid_until
			WHERE c.status <> 'pending'
			  AND least(w.observed + interval '1 minute', w.valid_until) <= now()
			  AND NOT EXISTS (
			      SELECT 1 FROM jammy.compliance r
			      WHERE r.instruction_id = w.instruction_id AND r.asset_id = c.asset_id
			  )
		)
		INSERT INTO jammy.compliance
			(instruction_id, asset_id, expected_kw, observed_reduction_kw, verdict)
		SELECT instruction_id, asset_id, expected, coalesce(reduction, 0),
		       CASE WHEN reduction IS NULL THEN 'no_data'
		            WHEN reduction >= expected * (1 - $2::numeric) THEN 'met' ELSE 'not_met' END
		FROM reductions ON CONFLICT (instruction_id, asset_id) DO NOTHING
		RETURNING verdict`,
		float64(graceSeconds), tolerance)
	if err != nil {
		return counts, err
	}
	verdicts, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return counts, err
	}
	for _, verdict := range verdicts {
		switch verdict {
		case "met":
			counts.Met++
		case "not_met":
			counts.NotMet++
		case "no_data":
			counts.NoData++
		}
	}
	return counts, nil
}

"""Refresh the solar ranking and return allocation inputs from the same snapshot."""

# Match the ingest gate's default allowance for producer clock skew.
MAX_FUTURE_SECONDS = 300


async def refresh_ranking(
    conn_or_cursor, *, state_max_age: int, abnormal_lookback: int,
    events=False, site_id="", generation=None, epoch=None,
):
    result = await conn_or_cursor.execute(
        """
        WITH settings AS (
            SELECT now() - make_interval(secs => %s) AS state_cutoff,
                   now() - make_interval(secs => %s) AS abnormal_cutoff,
                   now() + make_interval(secs => %s) AS future_cutoff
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
            SELECT 'ranking.updated', %s, %s, %s, jsonb_build_object('rows', coalesce((
                SELECT jsonb_agg(jsonb_build_object(
                    'asset_id', asset_id, 'rank_order', rank_order,
                    'cumulative_reduction_kw', round(cumulative_reduction_kw, 3)::text,
                    'last_curtailed_round_at', jammy.rfc3339_ms(last_curtailed_round_at),
                    'last_acked_at', jammy.rfc3339_ms(last_acked_at),
                    'abnormal', abnormal
                ) ORDER BY rank_order NULLS LAST, asset_id COLLATE "C")
                FROM ranked
            ), '[]'))
            WHERE %s AND (EXISTS (SELECT 1 FROM upserted) OR EXISTS (SELECT 1 FROM removed))
        )
        SELECT asset_id, rank_order, abnormal,
               CASE WHEN rank_order IS NOT NULL THEN power ELSE 0 END AS power
        FROM ranked
        ORDER BY rank_order NULLS LAST, asset_id COLLATE "C"
        """,
        (
            state_max_age, abnormal_lookback, MAX_FUTURE_SECONDS,
            site_id, generation, epoch, events,
        ),
    )
    return await result.fetchall()

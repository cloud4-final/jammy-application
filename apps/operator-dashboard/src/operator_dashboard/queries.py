"""Read dashboard data from a consistent PostgreSQL snapshot."""

import json
from contextlib import asynccontextmanager

from psycopg.rows import dict_row

STATUSES = ("accepted", "dispatching", "dispatched", "partially_dispatched", "expired")
ABNORMAL = ("no_telemetry", "over_capacity", "drop", "command_failed")
# Match the ranking refresh and ingest's default producer clock allowance.
FRESH_STATE = """
    s.event_time BETWEEN now() - make_interval(secs => %s) AND now() + interval '300 seconds'
"""

INSTRUCTIONS = """
    SELECT i.instruction_id, i.status, i.allocation_mode, i.target_reduction_kw,
           i.valid_from, i.valid_until, i.received_at,
           coalesce((SELECT sum(c.reduction_kw) FROM jammy.commands c
                     WHERE c.instruction_id = i.instruction_id AND c.status = 'acked'), 0)
               AS dispatched_kw,
           (SELECT sum(m.observed_reduction_kw) FROM jammy.compliance m
            WHERE m.instruction_id = i.instruction_id) AS observed_reduction_kw
    FROM jammy.instructions i
"""

RANKING = f"""
    SELECT r.rank_order, r.asset_id, a.tenant_id, a.capacity_kw,
           coalesce(greatest(s.primary_value, 0)::numeric, 0) AS current_power_kw,
           r.cumulative_reduction_kw, r.last_curtailed_round_at, r.last_acked_at,
           r.abnormal, r.updated_at
    FROM jammy.curtailment_ranking r
    JOIN jammy.assets a USING (asset_id)
    LEFT JOIN jammy.latest_state s ON s.routing_key = r.asset_id AND s.profile = 'solar'
        AND {FRESH_STATE}
"""

COMMAND_COLUMNS = """
    c.command_id, c.asset_id, c.reduction_kw, c.status, c.sent_at, c.acked_at,
    m.expected_kw, m.observed_reduction_kw, m.verdict
"""

SERIES = """
    SELECT minute, sum::numeric / nullif(count, 0) AS power_kw
    FROM jammy.summary_1m
    WHERE routing_key = %s AND profile = 'solar' AND count > 0
"""


@asynccontextmanager
async def read_cursor(pool):
    async with pool.connection(timeout=2) as conn, conn.cursor(row_factory=dict_row) as cursor:
        await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        yield cursor


async def overview(pool, state_max_age):
    async with read_cursor(pool) as cursor:
        await cursor.execute(
            f"""
            SELECT coalesce(sum(greatest(s.primary_value, 0)::numeric), 0) AS total_power_kw,
                   (SELECT count(*) FROM jammy.assets WHERE profile = 'solar') AS plant_count
            FROM jammy.latest_state s
            JOIN jammy.assets a ON a.asset_id = s.routing_key AND a.profile = 'solar'
            WHERE s.profile = 'solar' AND {FRESH_STATE}
            """, (state_max_age,),
        )
        result = await cursor.fetchone()
        await cursor.execute(
            """
            SELECT count(*) FILTER (WHERE rank_order IS NOT NULL) AS normal_count,
                   count(*) FILTER (WHERE rank_order IS NULL) AS abnormal_count
            FROM jammy.curtailment_ranking
            """
        )
        result.update(await cursor.fetchone())
        await cursor.execute(
            """
            SELECT reason, count(*) AS count FROM jammy.curtailment_ranking
            CROSS JOIN LATERAL unnest(abnormal) AS reason GROUP BY reason
            """
        )
        result["abnormal_counts"] = dict.fromkeys(ABNORMAL, 0)
        result["abnormal_counts"].update({row["reason"]: row["count"] for row in await cursor.fetchall()})
        await cursor.execute(
            """
            SELECT status, count(*) AS count FROM jammy.instructions
            WHERE received_at >= now() - interval '24 hours' GROUP BY status
            """
        )
        result["instruction_counts"] = dict.fromkeys(STATUSES, 0)
        result["instruction_counts"].update({row["status"]: row["count"] for row in await cursor.fetchall()})
        return result


async def instructions(pool, limit):
    async with read_cursor(pool) as cursor:
        await cursor.execute(
            INSTRUCTIONS + 'ORDER BY i.received_at DESC, i.instruction_id COLLATE "C" LIMIT %s',
            (limit,),
        )
        return await cursor.fetchall()


async def instruction_detail(pool, instruction_id):
    async with read_cursor(pool) as cursor:
        await cursor.execute(INSTRUCTIONS + "WHERE i.instruction_id = %s", (instruction_id,))
        instruction = await cursor.fetchone()
        if instruction is None:
            return None
        await cursor.execute(
            f"""
            SELECT {COMMAND_COLUMNS} FROM jammy.commands c
            LEFT JOIN jammy.compliance m USING (instruction_id, asset_id)
            WHERE c.instruction_id = %s ORDER BY c.asset_id COLLATE "C"
            """, (instruction_id,),
        )
        instruction["commands"] = await cursor.fetchall()
        await cursor.execute(
            """
            SELECT asset_id, reasons FROM jammy.allocation_exclusions
            WHERE instruction_id = %s ORDER BY asset_id COLLATE "C"
            """, (instruction_id,),
        )
        instruction["allocation_exclusions"] = await cursor.fetchall()
        return instruction


async def ranking(pool, state_max_age):
    async with read_cursor(pool) as cursor:
        await cursor.execute(
            RANKING + 'ORDER BY r.rank_order NULLS LAST, r.asset_id COLLATE "C"', (state_max_age,),
        )
        return await cursor.fetchall()


async def anomalies(pool, minutes):
    async with read_cursor(pool) as cursor:
        await cursor.execute(
            """
            SELECT kind, routing_key, window_start, window_end, details
            FROM jammy.incidents WHERE profile = 'solar'
              AND window_end >= now() - make_interval(mins => %s)
            ORDER BY window_end DESC, id DESC
            """, (minutes,),
        )
        return await cursor.fetchall()


async def plant_detail(pool, asset_id, instruction_id, *, state_max_age, grace_seconds):
    async with read_cursor(pool) as cursor:
        await cursor.execute(
            f"""
            SELECT a.asset_id, a.tenant_id, a.profile, a.capacity_kw,
                   coalesce(greatest(s.primary_value, 0)::numeric, 0) AS current_power_kw
            FROM jammy.assets a LEFT JOIN jammy.latest_state s
                ON s.routing_key = a.asset_id AND s.profile = 'solar'
                AND {FRESH_STATE}
            WHERE a.asset_id = %s AND a.profile = 'solar'
            """, (state_max_age, asset_id),
        )
        plant = await cursor.fetchone()
        if plant is None:
            return None
        await cursor.execute(RANKING + "WHERE r.asset_id = %s", (state_max_age, asset_id))
        plant["ranking"] = await cursor.fetchone()
        await cursor.execute(
            f"""
            SELECT {COMMAND_COLUMNS}, i.instruction_id, i.status AS instruction_status,
                   i.allocation_mode, i.target_reduction_kw, i.valid_from, i.valid_until, i.received_at
            FROM jammy.commands c
            JOIN jammy.instructions i USING (instruction_id)
            LEFT JOIN jammy.compliance m USING (instruction_id, asset_id)
            WHERE c.asset_id = %s
            ORDER BY i.received_at DESC, i.instruction_id COLLATE "C" LIMIT 50
            """, (asset_id,),
        )
        plant["commands"] = await cursor.fetchall()
        plant["measurement"] = None
        plant["reason"] = None
        if instruction_id is None:
            await cursor.execute(
                SERIES + "AND minute BETWEEN now() - interval '60 minutes' AND now() ORDER BY minute",
                (asset_id,),
            )
        else:
            await cursor.execute(
                """
                SELECT i.instruction_id, i.status, i.allocation_mode, i.valid_from, i.valid_until, i.body,
                       c.status AS command_status, m.verdict, e.reasons,
                       date_trunc('minute', i.valid_from, 'UTC') AS start_minute,
                       date_trunc('minute', grace_end, 'UTC')
                           + CASE WHEN grace_end = date_trunc('minute', grace_end, 'UTC')
                                  THEN interval '0' ELSE interval '1 minute' END AS observed_at
                FROM jammy.instructions i
                CROSS JOIN LATERAL (
                    SELECT i.valid_from + make_interval(secs => %s) AS grace_end
                ) grace
                LEFT JOIN jammy.commands c ON c.instruction_id = i.instruction_id AND c.asset_id = %s
                LEFT JOIN jammy.compliance m ON m.instruction_id = i.instruction_id AND m.asset_id = %s
                LEFT JOIN jammy.allocation_exclusions e
                    ON e.instruction_id = i.instruction_id AND e.asset_id = %s
                WHERE i.instruction_id = %s
                """, (grace_seconds, asset_id, asset_id, asset_id, instruction_id),
            )
            selected = await cursor.fetchone()
            if selected is None:
                return None
            plant["reason"] = allocation_reason(selected, asset_id)
            plant["measurement"] = await measurements(cursor, asset_id, selected)
            await cursor.execute(
                SERIES + """
                AND minute BETWEEN %s - interval '10 minutes'
                               AND least(%s + interval '10 minutes', now()) ORDER BY minute
                """, (asset_id, selected["start_minute"], selected["valid_until"]),
            )
        plant["series"] = await cursor.fetchall()
        return plant


async def measurements(cursor, asset_id, instruction):
    await cursor.execute(
        """
        WITH bounds AS (
            SELECT %s::timestamptz - interval '1 minute' AS baseline_at,
                   %s::timestamptz AS observed_at
        )
        SELECT %s::text AS instruction_id, baseline_at, observed_at,
               a.sum::numeric / nullif(a.count, 0) AS baseline_power_kw,
               b.sum::numeric / nullif(b.count, 0) AS observed_power_kw
        FROM bounds
        LEFT JOIN jammy.summary_1m a
            ON a.profile = 'solar' AND a.routing_key = %s AND a.minute = baseline_at
            AND baseline_at + interval '1 minute' <= now()
        LEFT JOIN jammy.summary_1m b
            ON b.profile = 'solar' AND b.routing_key = %s AND b.minute = observed_at
            AND observed_at + interval '1 minute' <= least(%s::timestamptz, now())
        """,
        (instruction["start_minute"], instruction["observed_at"], instruction["instruction_id"],
         asset_id, asset_id, instruction["valid_until"]),
    )
    return await cursor.fetchone()


def allocation_reason(selected, asset_id):
    routing_keys = json.loads(selected["body"]).get("routing_keys")
    if routing_keys is not None and asset_id not in routing_keys:
        return {"code": "not_targeted"}
    if selected["reasons"]:
        return {"code": "excluded", "reasons": selected["reasons"]}
    if selected["status"] == "accepted":
        return {"code": "awaiting_allocation"}
    status = selected["command_status"]
    if status is None:
        return {"code": "not_reached" if selected["allocation_mode"] == "ranking" else "no_allocation"}
    if status != "acked":
        return {"code": status}
    return {"code": selected["verdict"] or "awaiting_compliance"}

import asyncio
from decimal import Decimal

import psycopg
import pytest
import test_dispatch
from dispatcher.ranking import refresh_ranking
from psycopg.errors import CheckViolation

postgres = test_dispatch.postgres
dsn = test_dispatch.dsn


def test_ranking_schema_constraints(postgres):
    with psycopg.connect(postgres) as conn:
        with pytest.raises(CheckViolation), conn.transaction():
            conn.execute(
                """
                INSERT INTO jammy.instructions
                    (instruction_id, body, body_sha256, target_reduction_kw,
                     valid_from, valid_until, status, source, allocation_mode)
                VALUES ('bad-mode', '', '', 1, now(), now(), 'accepted', 'https', 'other')
                """
            )
        with pytest.raises(CheckViolation), conn.transaction():
            conn.execute(
                """
                INSERT INTO jammy.curtailment_ranking (asset_id, rank_order, abnormal)
                VALUES ('bad-rank', 1, ARRAY['no_telemetry'])
                """
            )


def refresh(dsn):
    async def exercise():
        async with await psycopg.AsyncConnection.connect(dsn) as conn:
            await refresh_ranking(conn, state_max_age=120, abnormal_lookback=900)

    asyncio.run(exercise())


def add_assets(conn, *assets):
    with conn.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO jammy.assets VALUES (%s, 'tenant-a', 'solar', 100)",
            [(asset,) for asset in assets],
        )
        cursor.executemany(
            "INSERT INTO jammy.latest_state VALUES (%s, 'solar', 40, now(), now())",
            [(asset,) for asset in assets],
        )


def test_ranks_by_first_ack_per_round_then_id_total_and_asset(dsn):
    with psycopg.connect(dsn) as conn:
        add_assets(conn, "A", "a", "b", "c", "d", "e", "f", "g")
        conn.execute(
            """
            INSERT INTO jammy.instructions
                (instruction_id, body, body_sha256, target_reduction_kw,
                 valid_from, valid_until, status, source, received_at)
            SELECT round, '', '', 50, now() - interval '1 hour', now(), 'dispatched',
                   'https', now() - received * interval '1 minute'
            FROM (VALUES ('round-a', 20), ('round-b', 30), ('round-z', 40))
                 AS rounds(round, received);

            INSERT INTO jammy.commands
                (command_id, instruction_id, asset_id, reduction_kw, generation, epoch,
                 status, sent_at, acked_at)
            SELECT gen_random_uuid(), round, asset, kw, 1, 0, status,
                   now() - interval '1 hour', now() - ack * interval '1 minute'
            FROM (VALUES ('round-a', 'a', 20, 'acked', 10),
                         ('round-a', 'b', 10, 'acked', 8),
                         ('round-a', 'c', 10, 'acked', 9),
                         ('round-a', 'e', 60000000000, 'acked', 9),
                         ('round-b', 'd', 1, 'acked', 10),
                         ('round-z', 'e', 60000000000, 'acked', 5),
                         ('round-a', 'f', 50, 'timeout', NULL),
                         ('round-b', 'f', 50, 'error', NULL),
                         ('round-z', 'g', 50, 'stale_epoch', NULL))
                 AS commands(round, asset, kw, status, ack)
            """
        )

    refresh(dsn)
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            """
            SELECT asset_id, rank_order, cumulative_reduction_kw,
                   last_curtailed_round_at, last_acked_at
            FROM jammy.curtailment_ranking ORDER BY rank_order
            """
        ).fetchall()
    assert [row[:3] for row in rows] == [
        (asset, rank, Decimal(kw))
        for rank, (asset, kw) in enumerate(
            [
                ("A", 0),
                ("f", 0),
                ("g", 0),
                ("solar-1", 0),
                ("b", 10),
                ("c", 10),
                ("a", 20),
                ("d", 1),
                ("e", 120000000000),
            ],
            1,
        )
    ]
    assert all(row[3:] == (None, None) for row in rows[:4])
    assert rows[4][3] == rows[5][3] == rows[6][3] == rows[7][3]
    assert rows[4][3] < rows[4][4]
    assert rows[8][3] > rows[7][3]


def test_ranking_excludes_abnormal_solar_assets(dsn):
    with psycopg.connect(dsn) as conn:
        add_assets(
            conn, "missing", "stale", "future", "drop", "covered", "failed", "recovered"
        )
        conn.execute(
            """
            DELETE FROM jammy.latest_state WHERE routing_key = 'missing';
            UPDATE jammy.latest_state SET event_time = now() - interval '121 seconds'
            WHERE routing_key = 'stale';
            UPDATE jammy.latest_state SET event_time = now() + interval '10 minutes'
            WHERE routing_key = 'future';
            UPDATE jammy.latest_state SET event_time = now() + interval '1 second'
            WHERE routing_key = 'solar-1';

            INSERT INTO jammy.assets VALUES ('synth', 'tenant-a', 'synth-small', 10);
            INSERT INTO jammy.incidents (routing_key, profile, kind, window_start, window_end, details)
            SELECT asset, profile, kind, now() - starts * interval '1 minute',
                   now() - ends * interval '1 minute', '{}'
            FROM (VALUES ('missing', 'solar', 'over_capacity', 4, 3),
                         ('drop', 'solar', 'drop', 4, 3),
                         ('covered', 'solar', 'drop', 2, 1),
                         ('recovered', 'solar', 'over_capacity', 17, 16),
                         ('solar-1', 'synth-small', 'drop', 3, 2))
                 AS incidents(asset, profile, kind, starts, ends);

            INSERT INTO jammy.instructions
                (instruction_id, body, body_sha256, target_reduction_kw,
                 valid_from, valid_until, status, source)
            SELECT round, '', '', 25, now() - interval '20 minutes',
                   now() + interval '1 minute', 'dispatched', 'https'
            FROM (VALUES ('earlier'), ('latest'), ('unsent')) AS rounds(round);

            INSERT INTO jammy.commands
                (command_id, instruction_id, asset_id, reduction_kw, generation, epoch,
                 status, sent_at, acked_at)
            SELECT gen_random_uuid(), round, asset, 5, 1, 0, status,
                   now() - sent * interval '1 minute',
                   CASE WHEN status = 'acked' THEN now() - interval '2 minutes' END
            FROM (VALUES ('latest', 'drop', 'acked', 2),
                         ('latest', 'covered', 'acked', 3),
                         ('latest', 'failed', 'timeout', 3),
                         ('unsent', 'failed', 'pending', NULL),
                         ('latest', 'recovered', 'stale_epoch', 3),
                         ('earlier', 'recovered', 'error', 3),
                         ('latest', 'solar-1', 'error', 16))
                 AS commands(round, asset, status, sent)
            """
        )

    refresh(dsn)
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT asset_id, rank_order, abnormal FROM jammy.curtailment_ranking"
        ).fetchall()
    assert {asset: (rank, reasons) for asset, rank, reasons in rows} == {
        "missing": (None, ["no_telemetry", "over_capacity"]),
        "stale": (None, ["no_telemetry"]),
        "future": (None, ["no_telemetry"]),
        "drop": (None, ["drop"]),
        "covered": (3, []),
        "failed": (None, ["command_failed"]),
        "recovered": (1, []),
        "solar-1": (2, []),
    }


def test_refresh_preserves_unchanged_updated_at_and_removes_deleted_assets(dsn):
    with psycopg.connect(dsn) as conn:
        add_assets(conn, "removed")
    refresh(dsn)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE jammy.curtailment_ranking SET updated_at = '2000-01-01'")
        conn.execute("DELETE FROM jammy.assets WHERE asset_id = 'solar-1'")
    refresh(dsn)
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT asset_id, updated_at = '2000-01-01' FROM jammy.curtailment_ranking"
        ).fetchall()
    assert rows == [("removed", True)]

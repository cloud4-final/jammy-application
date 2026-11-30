import asyncio
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg
import pytest
from jammy_common.config import CommonConfig
from operator_dashboard.auth import BasicAuth
from operator_dashboard.main import Settings, create_app, open_pool
from operator_dashboard.queries import read_cursor
from testcontainers.core.container import DockerContainer

ROOT = Path(__file__).resolve().parents[3]
NOW = datetime.now(UTC).replace(second=0, microsecond=0)
START = NOW - timedelta(minutes=45) + timedelta(seconds=30)
END = NOW - timedelta(minutes=30)


@pytest.fixture(scope="module")
def dsn():
    container = DockerContainer("postgres:17.12-trixie").with_env("POSTGRES_PASSWORD", "test")
    with container.with_exposed_ports(5432):
        uri = (
            f"postgresql://postgres:test@{container.get_container_host_ip()}:"
            f"{container.get_exposed_port(5432)}/postgres?connect_timeout=2"
        )
        deadline = time.monotonic() + 30
        while True:
            try:
                connection = psycopg.connect(uri)
                break
            except psycopg.OperationalError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.25)
        with connection:
            for migration in sorted((ROOT / "contracts/db/migrations").glob("*.up.sql")):
                connection.execute(migration.read_text())
            seed(connection)
        yield uri


def seed(conn):
    assets = ("excluded", "pending", "stale_epoch", "timeout", "error",
              "not_met", "no_data", "awaiting_compliance", "met", "no_command")
    with conn.cursor() as cursor:
        cursor.executemany("INSERT INTO jammy.assets VALUES (%s, 'tenant', 'solar', 50)",
                           [(asset,) for asset in assets])
        cursor.executemany(
            "INSERT INTO jammy.latest_state VALUES (%s, %s, %s, now() - (%s * interval '1 second'))",
            [("met", "solar", 12.25, 10), ("no_data", "solar", 4.25, 10),
             ("excluded", "solar", 30, 100), ("noise", "synth-small", 99, 10),
             ("pending", "solar", 2, -60), ("timeout", "solar", 100, -600),
             ("unregistered", "solar", 77, 10)],
        )
        cursor.execute(
            """INSERT INTO jammy.curtailment_ranking
               (asset_id, rank_order, cumulative_reduction_kw, abnormal)
               VALUES ('excluded', NULL, 0, ARRAY['no_telemetry','drop']), ('met', 1, 5, '{}')""",
        )
        cursor.executemany(
            """INSERT INTO jammy.instructions
               (instruction_id, body, body_sha256, target_reduction_kw, valid_from,
                valid_until, status, source, allocation_mode, received_at)
               VALUES (%s, '{}', 'hash', 20, %s, %s, %s, 'https', %s, %s)""",
            [("round/one", START, END, "dispatched", "ranking", NOW),
             ("old", START, END, "expired", None, NOW - timedelta(days=2))],
        )
        cursor.execute(
            "INSERT INTO jammy.allocation_exclusions VALUES ('round/one', 'excluded', ARRAY['drop'])"
        )
        cursor.executemany(
            """INSERT INTO jammy.commands
               (command_id, instruction_id, asset_id, reduction_kw, generation, epoch,
                status, sent_at, acked_at)
               VALUES (%s, 'round/one', %s, 5, 1, 1, %s, %s, %s)""",
            [(uuid4(), asset, status, START, START if status == "acked" else None)
             for asset, status in {
                 "pending": "pending", "stale_epoch": "stale_epoch", "timeout": "timeout",
                 "error": "error", "not_met": "acked", "no_data": "acked",
                 "awaiting_compliance": "acked", "met": "acked",
             }.items()],
        )
        cursor.execute(
            """INSERT INTO jammy.compliance
               (instruction_id, asset_id, expected_kw, observed_reduction_kw, verdict)
               VALUES ('round/one', 'met', 5, 5, 'met'),
                      ('round/one', 'not_met', 5, 2.5, 'not_met'),
                      ('round/one', 'no_data', 5, 0, 'no_data')""",
        )
        cursor.executemany(
            """INSERT INTO jammy.summary_1m (profile, routing_key, minute, count, sum, min, max)
               VALUES ('solar', 'met', %s, 2, 21, 10, 11)""",
            [(NOW - timedelta(minutes=minutes),) for minutes in (57, 46, 42, 10)],
        )
        cursor.execute(
            """INSERT INTO jammy.incidents
               (routing_key, profile, kind, window_start, window_end, details)
               VALUES ('excluded', 'solar', 'drop', now() - interval '2 minutes',
                       now() - interval '1 minute', '{"kw":10}')""",
        )


def test_plant_outside_routing_keys_is_not_targeted(dsn, monkeypatch):
    with psycopg.connect(dsn) as conn:
        conn.execute(
            """INSERT INTO jammy.instructions
               (instruction_id, body, body_sha256, target_reduction_kw, valid_from,
                valid_until, status, source, allocation_mode, received_at)
               VALUES ('targeted', %s, 'hash', 1, %s, %s, 'expired', 'https', 'ranking', %s)""",
            (b'{"routing_keys":["met"]}', START, END, NOW - timedelta(days=3)),
        )

    async def exercise(client, pool):
        for asset, reason in (("no_command", "not_targeted"), ("met", "not_reached")):
            response = await client.get(f"/api/plants/{asset}", params={"instruction_id": "targeted"})
            assert response.json()["reason"] == {"code": reason}

    try:
        with_app(dsn, monkeypatch, exercise)
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute("DELETE FROM jammy.instructions WHERE instruction_id = 'targeted'")


def test_targeted_plant_of_accepted_instruction_awaits_allocation(dsn, monkeypatch):
    with psycopg.connect(dsn) as conn:
        conn.execute(
            """INSERT INTO jammy.instructions
               (instruction_id, body, body_sha256, target_reduction_kw, valid_from,
                valid_until, status, source, received_at)
               VALUES ('waiting', %s, 'hash', 1, %s, %s, 'accepted', 'https', %s)""",
            (b'{"routing_keys":["met"]}', START, END, NOW - timedelta(days=3)),
        )

    async def exercise(client, pool):
        for asset, reason in (("met", "awaiting_allocation"), ("no_command", "not_targeted")):
            response = await client.get(f"/api/plants/{asset}", params={"instruction_id": "waiting"})
            assert response.json()["reason"] == {"code": reason}

    try:
        with_app(dsn, monkeypatch, exercise)
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute("DELETE FROM jammy.instructions WHERE instruction_id = 'waiting'")


def with_app(dsn, monkeypatch, callback, *, grace_seconds=120):
    monkeypatch.setenv("SITE_ID", "test")
    monkeypatch.setenv("DATABASE_URL", dsn)

    async def exercise():
        pool = await open_pool(CommonConfig.from_env())
        try:
            settings = Settings(
                BasicAuth({"operator": b"pw"}), b"key", "http://upstream", 60, grace_seconds,
            )
            app = create_app(pool, settings, None)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://dashboard",
                auth=("operator", "pw"),
            ) as client:
                await callback(client, pool)
        finally:
            await pool.close()

    asyncio.run(exercise())


def test_overview_ranking_and_anomalies(dsn, monkeypatch):
    async def exercise(client, pool):
        response = await client.get("/api/overview")
        assert response.status_code == 200
        assert response.json() == {
            "total_power_kw": "18.500", "plant_count": 10, "normal_count": 1, "abnormal_count": 1,
            "abnormal_counts": {
                "no_telemetry": 1, "over_capacity": 0, "drop": 1, "command_failed": 0,
            },
            "instruction_counts": {
                "accepted": 0, "dispatching": 0, "dispatched": 1,
                "partially_dispatched": 0, "expired": 0,
            },
        }
        rankings = (await client.get("/api/ranking")).json()
        assert [(r["asset_id"], r["rank_order"], r["current_power_kw"]) for r in rankings] == [
            ("met", 1, "12.250"), ("excluded", None, "0.000"),
        ]
        anomalies = (await client.get("/api/anomalies")).json()
        assert [(a["routing_key"], a["kind"], a["details"]) for a in anomalies] == [
            ("excluded", "drop", {"kw": 10}),
        ]

    with_app(dsn, monkeypatch, exercise)


def test_instruction_rows_and_detail(dsn, monkeypatch):
    async def exercise(client, pool):
        instructions = (await client.get("/api/instructions?limit=2")).json()
        recent, old = instructions
        assert recent["instruction_id"] == "round/one"
        assert recent["dispatched_kw"] == "20.000"
        assert recent["observed_reduction_kw"] == "7.500"
        assert old["dispatched_kw"] == "0.000"
        assert old["observed_reduction_kw"] is None
        response = await client.get("/api/instructions/round%2Fone")
        assert response.status_code == 200
        detail = response.json()
        commands = {row["asset_id"]: row for row in detail["commands"]}
        assert commands["met"]["expected_kw"] == "5.000"
        assert commands["met"]["observed_reduction_kw"] == "5.000"
        assert commands["met"]["verdict"] == "met"
        assert commands["met"]["acked_at"].endswith("Z")
        assert detail["allocation_exclusions"] == [{"asset_id": "excluded", "reasons": ["drop"]}]

    with_app(dsn, monkeypatch, exercise)


def test_plant_reasons_and_windows(dsn, monkeypatch):
    async def exercise(client, pool):
        for asset, reason in {
            "excluded": "excluded", "pending": "pending", "stale_epoch": "stale_epoch",
            "timeout": "timeout", "error": "error", "not_met": "not_met", "no_data": "no_data",
            "awaiting_compliance": "awaiting_compliance", "met": "met", "no_command": "not_reached",
        }.items():
            response = await client.get(f"/api/plants/{asset}", params={"instruction_id": "round/one"})
            assert response.status_code == 200
            assert response.json()["reason"]["code"] == reason
            if asset == "excluded":
                assert response.json()["reason"]["reasons"] == ["drop"]
        old = await client.get("/api/plants/met", params={"instruction_id": "old"})
        assert old.json()["reason"]["code"] == "no_allocation"
        recent = (await client.get("/api/plants/met")).json()
        selected = (await client.get("/api/plants/met", params={"instruction_id": "round/one"})).json()
        assert len(recent["series"]) == 4
        assert len(selected["series"]) == 2
        assert selected["series"][0]["power_kw"] == "10.500"
        assert selected["measurement"]["baseline_at"] == (NOW - timedelta(minutes=46)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        assert selected["measurement"]["observed_at"] == (NOW - timedelta(minutes=42)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        assert selected["measurement"]["observed_power_kw"] == "10.500"
        assert selected["commands"][0]["instruction_id"] == "round/one"

    with_app(dsn, monkeypatch, exercise)


def test_plant_observed_minute_when_grace_ends_on_minute_boundary(dsn, monkeypatch):
    async def exercise(client, pool):
        response = await client.get("/api/plants/met", params={"instruction_id": "round/one"})
        assert response.status_code == 200
        measurement = response.json()["measurement"]
        assert measurement["observed_at"] == (NOW - timedelta(minutes=42)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        assert measurement["observed_power_kw"] == "10.500"

    with_app(dsn, monkeypatch, exercise, grace_seconds=150)


def test_read_only_connection_defaults_and_query_transactions(dsn, monkeypatch):
    async def exercise(client, pool):
        async with pool.connection() as conn:
            assert await (await conn.execute("SHOW default_transaction_read_only")).fetchone() == ("on",)
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            async with read_cursor(pool) as cursor:
                await cursor.execute("DELETE FROM jammy.assets")
        async with read_cursor(pool) as cursor:
            await cursor.execute("SHOW transaction_isolation")
            assert (await cursor.fetchone())["transaction_isolation"] == "repeatable read"

    with_app(dsn, monkeypatch, exercise)


def test_read_api_rejects_invalid_inputs(dsn, monkeypatch):
    async def exercise(client, pool):
        for path in ("/api/instructions?limit=0", "/api/instructions?limit=201",
                     "/api/anomalies?minutes=0", "/api/anomalies?minutes=1441"):
            assert (await client.get(path)).status_code == 422
        for path in ("/api/instructions/unknown", "/api/instructions/round%00one",
                     "/api/plants/unknown", "/api/plants/met?instruction_id=unknown",
                     "/api/plants/met?instruction_id=round%00one"):
            assert (await client.get(path)).status_code == 404

    with_app(dsn, monkeypatch, exercise)

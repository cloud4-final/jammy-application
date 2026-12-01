import asyncio
import json
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import nats
import psycopg
import pytest
import test_dispatch
from dispatcher import control_events
from dispatcher.commands import Dispatcher, _RankingFenceLost
from dispatcher.control_events import ControlEventRelay
from dispatcher.leader import Leader
from dispatcher.lease import Lease, LeaseState
from dispatcher.main import serve
from dispatcher.sqs_drain import SQSDrain
from jammy_common.config import CommonConfig, ConfigError
from nats.errors import Error as NatsError
from psycopg.errors import CheckViolation
from psycopg_pool import AsyncConnectionPool
from testcontainers.core.container import DockerContainer

postgres = test_dispatch.postgres


@pytest.fixture
def dsn(postgres):
    test_dispatch.dsn.__wrapped__(postgres)
    with psycopg.connect(postgres) as conn:
        conn.execute("TRUNCATE jammy.control_events")
    return postgres


def test_control_events_schema(dsn):
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            """
            INSERT INTO jammy.control_events (event_type, site_id, data)
            VALUES ('ranking.updated', 'site-a', '{}')
            RETURNING event_id IS NOT NULL, published_at,
                      jammy.rfc3339_ms('2026-11-30 01:02:03.4567+09')
            """
        ).fetchone()
        assert row == (True, None, "2026-11-29T16:02:03.456Z")
        with pytest.raises(CheckViolation), conn.transaction():
            conn.execute(
                "INSERT INTO jammy.control_events (event_type, site_id, data) "
                "VALUES ('other', 'site-a', '{}')"
            )


async def events(pool, event_type=None):
    async with pool.connection() as conn:
        rows = await conn.execute(
            """
            SELECT event_type, site_id, instruction_id, generation, epoch, data
            FROM jammy.control_events
            WHERE %s::text IS NULL OR event_type = %s
            ORDER BY seq
            """,
            (event_type, event_type),
        )
        return await rows.fetchall()


@asynccontextmanager
async def leading(dsn):
    async with AsyncConnectionPool(dsn, open=False) as pool:
        leader = Leader(pool, holder="a")
        generation = await leader.try_acquire()
        try:
            yield pool, leader, generation
        finally:
            await leader.release()


def dispatcher_for(leader, client=None, url="", **settings):
    settings.setdefault("control_events", True)
    return Dispatcher(client, url, leader, Lease.disabled(), site_id="site-a", **settings)


async def accept(command):
    return 200


@pytest.mark.parametrize("enabled", [True, False])
def test_sqs_drain_events(dsn, enabled):
    now = datetime.now(UTC)
    body = json.dumps({
        "instruction_id": "queued",
        "valid_from": "2026-11-23T01:00:00Z",
        "valid_until": (now + timedelta(hours=1)).isoformat(),
        "target_reduction_kw": "25.000",
    }).encode()

    async def exercise():
        async with leading(dsn) as (pool, leader, _):
            drain = SQSDrain(None, "", None, control_events=enabled, site_id="site-a")
            assert await drain._insert(leader.transaction, body) == "inserted"
            assert await drain._insert(leader.transaction, body) == "duplicate"
            received = await events(pool)
            if not enabled:
                assert received == []
            else:
                [(kind, site, instruction_id, generation, epoch, data)] = received
                assert (kind, site, instruction_id, generation, epoch) == (
                    "instruction.received", "site-a", "queued", None, None,
                )
                assert (data["status"], data["source"], data["routing_keys"]) == (
                    "accepted", "sqs", None,
                )
                assert data["target_reduction_kw"] == "25.000"
            async with pool.connection() as conn:
                await conn.execute("UPDATE jammy.instructions SET valid_until = now()")
            assert await drain._insert(leader.transaction, body) == "duplicate"
            assert await drain._insert(leader.transaction, body) == "duplicate"
            assert [row[5] for row in await events(pool, "instruction.status")] == (
                [{"status": "expired", "previous_status": "accepted"}] if enabled else []
            )

    asyncio.run(exercise())


@pytest.mark.parametrize("enabled", [True, False])
def test_dispatch_events(dsn, enabled):
    async def exercise():
        async with leading(dsn) as (pool, leader, generation):
            instruction_id = await test_dispatch.insert_instruction(pool)
            async with (
                test_dispatch.plant_gateway(accept) as url,
                httpx.AsyncClient() as client,
            ):
                dispatcher = dispatcher_for(leader, client, url, control_events=enabled)
                assert await dispatcher.dispatch_one()
            commands, status = await test_dispatch.statuses(pool, instruction_id)
            assert status == "dispatched"
            if not enabled:
                assert await events(pool) == []
                return
            allocated, result, finished = await events(pool)
            command_id = str(commands[0][0])
            common = ("site-a", instruction_id, generation, 0)
            assert allocated == ("instruction.allocated", *common, {
                "allocation_mode": "proportional",
                "commands": [
                    {"command_id": command_id, "asset_id": "solar-1", "reduction_kw": "25.000"},
                ],
                "exclusions": [],
            })
            assert result[:5] == ("command.result", *common)
            assert result[5] | {"sent_at": None, "acked_at": None} == {
                "command_id": command_id, "asset_id": "solar-1", "reduction_kw": "25.000",
                "status": "acked", "sent_at": None, "acked_at": None,
            }
            assert result[5]["sent_at"].endswith("Z") and result[5]["acked_at"].endswith("Z")
            assert finished == ("instruction.status", *common, {
                "status": "dispatched", "previous_status": "dispatching",
            })

    asyncio.run(exercise())


def test_resumed_dispatch_reuses_command_without_second_allocation(dsn):
    async def exercise():
        async with leading(dsn) as (pool, leader, generation):
            await test_dispatch.insert_instruction(pool)
            _, pending = await dispatcher_for(leader)._claim(generation, 0)
            await leader.release()
            resumed = await leader.try_acquire()
            async with (
                test_dispatch.plant_gateway(accept) as url,
                httpx.AsyncClient() as client,
            ):
                assert await dispatcher_for(leader, client, url).dispatch_one()
            assert len(await events(pool, "instruction.allocated")) == 1
            [result] = await events(pool, "command.result")
            assert result[3] == resumed
            assert result[5]["command_id"] == str(pending[0]["command_id"])

    asyncio.run(exercise())


def test_superseded_command_result_writes_no_event(dsn):
    async def exercise():
        async with leading(dsn) as (pool, leader, _):
            await test_dispatch.insert_instruction(pool)

            async def supersede(command):
                async with pool.connection() as conn:
                    await conn.execute("UPDATE jammy.commands SET generation = generation + 1")
                return 200

            async with (
                test_dispatch.plant_gateway(supersede) as url,
                httpx.AsyncClient() as client,
            ):
                assert await dispatcher_for(leader, client, url).dispatch_one()
            assert await events(pool, "command.result") == []
            assert await events(pool, "instruction.status") == []

    asyncio.run(exercise())


@pytest.mark.parametrize("enabled", [True, False])
def test_ranking_events_only_on_change(dsn, enabled):
    async def exercise():
        async with leading(dsn) as (pool, leader, generation):
            dispatcher = dispatcher_for(
                leader, allocation_mode="ranking", control_events=enabled,
            )
            await dispatcher.refresh_ranking()
            await dispatcher.refresh_ranking()
            received = await events(pool)
            if not enabled:
                assert received == []
                return
            row = {
                "asset_id": "solar-1", "rank_order": 1, "cumulative_reduction_kw": "0.000",
                "last_curtailed_round_at": None, "last_acked_at": None, "abnormal": [],
            }
            assert received == [
                ("ranking.updated", "site-a", None, generation, 0, {"rows": [row]}),
            ]
            async with pool.connection() as conn:
                await conn.execute("DELETE FROM jammy.assets")
            await dispatcher.refresh_ranking()
            assert (await events(pool))[-1][5] == {"rows": []}

    asyncio.run(exercise())


def test_fenced_ranking_refresh_writes_no_event(dsn):
    async def exercise():
        async with leading(dsn) as (pool, leader, _):
            dispatcher = dispatcher_for(leader, allocation_mode="ranking")
            original = dispatcher._check_ranking_fence
            checks = []

            async def lose_after_refresh(*args):
                checks.append(args)
                if len(checks) == 2:
                    raise _RankingFenceLost
                await original(*args)

            dispatcher._check_ranking_fence = lose_after_refresh
            await dispatcher.refresh_ranking()
            assert len(checks) == 2
            assert await events(pool) == []

    asyncio.run(exercise())


@pytest.mark.parametrize("enabled", [True, False])
def test_expire_events(dsn, enabled):
    async def exercise():
        async with leading(dsn) as (pool, leader, generation):
            first = await test_dispatch.insert_instruction(pool)
            second = await test_dispatch.insert_instruction(pool)
            async with pool.connection() as conn:
                await conn.execute("UPDATE jammy.instructions SET valid_until = now()")
                await conn.execute(
                    "UPDATE jammy.instructions SET status = 'dispatching' "
                    "WHERE instruction_id = %s",
                    (second,),
                )
            dispatcher = dispatcher_for(leader, control_events=enabled)
            await dispatcher.expire()
            await dispatcher.expire()
            received = {row[2]: (row[3], row[4], row[5]) for row in await events(pool)}
            assert len(await events(pool)) == (2 if enabled else 0)
            if enabled:
                assert received == {
                    instruction_id: (
                        generation, 0, {"status": "expired", "previous_status": previous},
                    )
                    for instruction_id, previous in ((first, "accepted"), (second, "dispatching"))
                }

    asyncio.run(exercise())


@pytest.fixture(scope="module")
def nats_url():
    # A fixed host port survives the stop and start in the outage test.
    port = test_dispatch.free_port()
    broker = (
        DockerContainer("nats:2.15.3")
        .with_command("--jetstream --store_dir /data")
        .with_bind_ports(4222, port)
    )
    with broker:
        url = f"nats://{broker.get_container_host_ip()}:{port}"
        asyncio.run(wait_for_nats(url))
        yield url, broker.get_wrapped_container()


async def wait_for_nats(url):
    async with asyncio.timeout(30):
        while True:
            try:
                client = await nats.connect(url, allow_reconnect=False, connect_timeout=1)
                await client.jetstream().account_info()
                await client.close()
                return
            except (OSError, NatsError, TimeoutError):
                await asyncio.sleep(0.1)


class Counter:
    def __init__(self):
        self.values = {}

    def add(self, value, attributes):
        result = attributes["result"]
        self.values[result] = self.values.get(result, 0) + value


class Gauge:
    value = None

    def set(self, value):
        self.value = value


async def held():
    return LeaseState(True, 0)


def relay_for(pool, stream, active_lease=held, **settings):
    return ControlEventRelay(
        pool, active_lease, stream=stream, max_age=3600, max_bytes=1024 * 1024,
        counter=Counter(), backlog=Gauge(), **settings,
    )


async def add_events(pool, count=3):
    async with pool.connection() as conn:
        for index in range(count):
            await conn.execute(
                """
                INSERT INTO jammy.control_events
                    (event_type, site_id, instruction_id, generation, epoch, data)
                VALUES ('command.result', 'site-a', %s, 2, 3, '{"status": "acked"}')
                """,
                (f"instruction-{index}",),
            )


async def unpublished(pool):
    async with pool.connection() as conn:
        row = await conn.execute(
            "SELECT count(*) FROM jammy.control_events WHERE published_at IS NULL"
        )
        return (await row.fetchone())[0]


@asynccontextmanager
async def relaying(dsn, url):
    stream = f"control-{time.monotonic_ns()}"
    async with AsyncConnectionPool(dsn, open=False) as pool:
        client = await nats.connect(url, reconnect_time_wait=0.1, max_reconnect_attempts=-1)
        try:
            relay = relay_for(pool, stream)
            js = client.jetstream()
            await relay.prepare(js)
            yield pool, relay, js, stream
        finally:
            await client.close()


def test_relay_publishes_rows_and_marks_them(dsn, nats_url):
    async def exercise():
        async with relaying(dsn, nats_url[0]) as (pool, relay, js, stream):
            await relay.prepare(js)  # An existing stream is updated.
            await add_events(pool)
            assert not await relay.publish_once(js)
            assert await unpublished(pool) == 0
            assert (relay.counter.values, relay.backlog.value) == ({"published": 3}, 3)
            info = await js.stream_info(stream)
            assert info.state.messages == 3
            assert info.config.subjects == [f"jammy.control.{stream}.>"]
            assert (info.config.discard, info.config.duplicate_window) == ("new", 120)
            message = await js.get_msg(stream, 1)
            envelope = json.loads(message.data)
            assert message.subject == f"jammy.control.{stream}.command.result"
            assert message.headers == {
                "Nats-Msg-Id": envelope["event_id"],
                "Content-Type": "application/json",
                "Jammy-Event-Type": "command.result",
                "Nats-Expected-Stream": stream,
            }
            assert envelope.pop("occurred_at").endswith("Z")
            assert envelope.pop("event_id")
            assert envelope.pop("seq") > 0
            assert envelope == {
                "schema_version": 1, "event_type": "command.result", "site_id": "site-a",
                "instruction_id": "instruction-0", "generation": 2, "epoch": 3,
                "data": {"status": "acked"},
            }

    asyncio.run(exercise())


def test_relay_keeps_rows_during_outage(dsn, nats_url):
    url, container = nats_url

    async def exercise():
        async with relaying(dsn, url) as (pool, relay, js, stream):
            await add_events(pool)
            await asyncio.to_thread(container.stop)
            try:
                with pytest.raises((NatsError, TimeoutError)):
                    await relay.publish_once(js)
                assert await unpublished(pool) == 3
            finally:
                await asyncio.to_thread(container.start)
            await wait_for_nats(url)
            await relay.publish_once(js)
            assert await unpublished(pool) == 0
            assert (await js.stream_info(stream)).state.messages == 3

    asyncio.run(exercise())


def test_relay_republishes_after_failed_mark_without_duplicates(dsn, nats_url, monkeypatch):
    async def exercise():
        async with relaying(dsn, nats_url[0]) as (pool, relay, js, stream):
            await add_events(pool)

            async def fail(seqs):
                raise psycopg.OperationalError("lost before update")

            with monkeypatch.context() as patch:
                patch.setattr(relay, "_mark", fail)
                with pytest.raises(psycopg.OperationalError):
                    await relay.publish_once(js)
            assert await unpublished(pool) == 3
            await relay.publish_once(js)
            assert await unpublished(pool) == 0
            assert (await js.stream_info(stream)).state.messages == 3

    asyncio.run(exercise())


def test_relay_without_active_lease_publishes_nothing(dsn):
    async def inactive():
        return LeaseState(False, 0)

    async def exercise():
        async with AsyncConnectionPool(dsn, open=False) as pool:
            await add_events(pool)
            relay = relay_for(pool, "unused", inactive)
            assert not await relay.publish_once(None)
            assert (await unpublished(pool), relay.backlog.value) == (3, 3)

    asyncio.run(exercise())


def test_relay_purges_only_old_published_rows(dsn):
    async def exercise():
        async with AsyncConnectionPool(dsn, open=False) as pool:
            await add_events(pool)
            async with pool.connection() as conn:
                await conn.execute(
                    """
                    UPDATE jammy.control_events SET occurred_at = now() - interval '30 days',
                        published_at = CASE instruction_id
                            WHEN 'instruction-0' THEN now() - interval '8 days'
                            WHEN 'instruction-1' THEN now() - interval '6 days' END
                    """
                )
            await relay_for(pool, "unused").purge()
            async with pool.connection() as conn:
                rows = await conn.execute(
                    "SELECT instruction_id FROM jammy.control_events ORDER BY seq"
                )
                assert await rows.fetchall() == [("instruction-1",), ("instruction-2",)]

    asyncio.run(exercise())


def test_relay_reports_backlog_while_nats_is_unreachable_at_start(dsn, monkeypatch):
    monkeypatch.setenv("NATS_URL", "nats://127.0.0.1:1")
    monkeypatch.setattr(control_events, "CONNECT_TIMEOUT_SECONDS", 0.2)

    async def exercise():
        async with AsyncConnectionPool(dsn, open=False) as pool:
            await add_events(pool)
            relay = relay_for(pool, f"control-{time.monotonic_ns()}")
            stop = asyncio.Event()
            cfg = CommonConfig("site-a", "relay-test", 8080, 0, "info", 25, "jetstream")
            task = asyncio.create_task(relay.run(stop, cfg))
            try:
                async with asyncio.timeout(10):
                    while relay.counter.values.get("error", 0) < 2:
                        await asyncio.sleep(0.05)
            finally:
                stop.set()
                async with asyncio.timeout(5):
                    await task
            assert relay.backlog.value == 3

    asyncio.run(exercise())


def test_relay_run_publishes_and_survives_errors(dsn, nats_url, monkeypatch):
    monkeypatch.setenv("NATS_URL", nats_url[0])
    stream = f"control-{time.monotonic_ns()}"

    async def exercise():
        async with AsyncConnectionPool(dsn, open=False) as pool:
            await add_events(pool)
            calls = []

            async def flaky():
                calls.append(None)
                if len(calls) == 1:
                    raise psycopg.OperationalError("unavailable")
                return LeaseState(True, 0)

            relay = relay_for(pool, stream, flaky)
            stop = asyncio.Event()
            cfg = CommonConfig("site-a", "relay-test", 8080, 0, "info", 25, "jetstream")
            task = asyncio.create_task(relay.run(stop, cfg))
            try:
                async with asyncio.timeout(15):
                    while await unpublished(pool):
                        await asyncio.sleep(0.05)
            finally:
                stop.set()
                async with asyncio.timeout(5):
                    await task
            assert relay.counter.values == {"error": 1, "published": 3}

    asyncio.run(exercise())


def test_blocked_publish_does_not_block_dispatch(dsn):
    async def exercise():
        async with leading(dsn) as (pool, leader, _):
            await add_events(pool, 1)
            instruction_id = await test_dispatch.insert_instruction(pool)
            publishing = asyncio.Event()

            class SilentJetStream:
                async def publish(self, *args, **kwargs):
                    publishing.set()
                    await asyncio.Event().wait()

            async with (
                test_dispatch.plant_gateway(accept) as url,
                httpx.AsyncClient() as client,
            ):
                dispatcher = dispatcher_for(leader, client, url)
                relay = relay_for(pool, "unused", dispatcher.active_lease)
                task = asyncio.create_task(relay.publish_once(SilentJetStream()))
                try:
                    async with asyncio.timeout(5):
                        await publishing.wait()
                        assert await dispatcher.dispatch_one()
                    assert not task.done()
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            assert (await test_dispatch.statuses(pool, instruction_id))[1] == "dispatched"

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ({"CONTROL_EVENTS_STREAM": ""}, "CONTROL_EVENTS_STREAM is required"),
        ({"CONTROL_EVENTS_STREAM": "control.a"}, "invalid CONTROL_EVENTS_STREAM"),
        ({"NATS_URL": ""}, "NATS_URL is required"),
        ({"DB_POOL_MAX": "1"}, "DB_POOL_MAX must be at least 2"),
        ({"CONTROL_EVENTS_MAX_AGE": "0s"}, "CONTROL_EVENTS_MAX_AGE must be positive"),
        ({"CONTROL_EVENTS_ENABLED": "yes"}, "CONTROL_EVENTS_ENABLED must be true or false"),
    ],
)
def test_serve_rejects_invalid_control_event_settings(monkeypatch, settings, message):
    for name, value in ({
        "PLANT_GATEWAY_URL": "http://plantsim.test",
        "LEASE_MODE": "disabled",
        "SQS_QUEUE_URL": "",
        "DB_POOL_MIN": "1",
        "DB_POOL_MAX": "2",
        "CONTROL_EVENTS_ENABLED": "true",
        "CONTROL_EVENTS_STREAM": "control-a",
        "NATS_URL": "nats://127.0.0.1:1",
    } | settings).items():
        monkeypatch.setenv(name, value)
    cfg = CommonConfig("site-a", "dispatcher-a1", 8080, 0, "info", 25, "direct-db")

    async def exercise():
        async with asyncio.timeout(5):
            await serve(asyncio.Event(), cfg)

    with pytest.raises(ConfigError, match=f"^{message}$"):
        asyncio.run(exercise())


@pytest.mark.parametrize("enabled", ["false", "true"])
def test_dispatcher_process_with_control_events(dsn, enabled):
    settings = {"CONTROL_EVENTS_ENABLED": enabled, "NATS_URL": ""}
    if enabled == "true":
        # An unreachable NATS server must not affect dispatch or readiness.
        settings |= {"CONTROL_EVENTS_STREAM": "control-a", "NATS_URL": "nats://127.0.0.1:1"}

    async def exercise(port):
        async with (
            AsyncConnectionPool(dsn, open=False) as pool,
            httpx.AsyncClient() as client,
            test_dispatch.plant_gateway(accept) as url,
        ):
            instruction_id = await test_dispatch.insert_instruction(pool)
            async with test_dispatch.dispatcher_process(dsn, url, port, **settings):
                async with asyncio.timeout(15):
                    while (await test_dispatch.statuses(pool, instruction_id))[1] != "dispatched":
                        await asyncio.sleep(0.05)
                response = await client.get(f"http://127.0.0.1:{port}/readyz")
                assert response.status_code == 200
            assert bool(await events(pool, "command.result")) == (enabled == "true")

    asyncio.run(exercise(test_dispatch.free_port()))


def shape(value):
    if isinstance(value, dict):
        return {key: shape(item) for key, item in value.items()}
    if isinstance(value, list) and value and isinstance(value[0], dict):
        return [shape(value[0])]
    return None


def test_contract_examples_match_published_envelopes(dsn):
    root = Path(__file__).resolve().parents[3]
    cases = json.loads((root / "contracts/testdata/control_event_cases.json").read_text())
    published = {}

    class JetStream:
        async def publish(self, subject, body, **kwargs):
            message = json.loads(body)
            published.setdefault(message["event_type"], message)

    async def exercise():
        async with leading(dsn) as (pool, leader, _):
            async with pool.connection() as conn:
                await conn.execute(
                    "INSERT INTO jammy.assets VALUES ('solar-2','tenant-a','solar',100)"
                )
            body = json.dumps({
                "instruction_id": "queued",
                "valid_from": "2026-11-23T01:00:00Z",
                "valid_until": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
                "target_reduction_kw": "25.000",
            }).encode()
            drain = SQSDrain(None, "", None, control_events=True, site_id="site-a")
            await drain._insert(leader.transaction, body)
            async with (
                test_dispatch.plant_gateway(accept) as url,
                httpx.AsyncClient() as client,
            ):
                dispatcher = dispatcher_for(leader, client, url, allocation_mode="ranking")
                assert await dispatcher.dispatch_one()
            await relay_for(pool, "unused").publish_once(JetStream())

    asyncio.run(exercise())
    assert {case["event_type"]: shape(case) for case in cases} == {
        event_type: shape(message) for event_type, message in published.items()
    }
    assert len(cases) == 5


def test_relay_stops_batch_when_lease_is_lost(dsn):
    sent = []

    class JetStream:
        async def publish(self, subject, body, **kwargs):
            sent.append(json.loads(body)["instruction_id"])

    async def until_first_publish():
        return LeaseState(not sent, 0)

    async def exercise():
        async with AsyncConnectionPool(dsn, open=False) as pool:
            await add_events(pool)
            relay = relay_for(pool, "unused", until_first_publish)
            assert not await relay.publish_once(JetStream())
            assert sent == ["instruction-0"]
            assert await unpublished(pool) == 2
            assert relay.counter.values == {"published": 1}

    asyncio.run(exercise())

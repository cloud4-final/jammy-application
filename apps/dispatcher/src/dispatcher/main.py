"""Run the leader-fenced dispatcher and its admin endpoints."""

import asyncio
import logging as std_logging
from decimal import Decimal

import boto3
import httpx
from botocore.exceptions import BotoCoreError, ClientError
from jammy_common import db, lifecycle, logging, obs
from jammy_common.admin import AdminServer
from jammy_common.config import (
    CommonConfig,
    ConfigError,
    config_error_exit,
    env,
    env_duration,
    env_int,
    env_ratio,
    parse_bool,
    positive_int,
    positive_size,
    validate_nats_url,
)
from psycopg import Error
from psycopg_pool import PoolTimeout

from .commands import Dispatcher
from .compliance import check_compliance
from .control_events import ControlEventRelay
from .leader import Leader
from .lease import AWS_CONFIG, Lease
from .sqs_drain import SQS_CONFIG, SQSDrain

SERVICE = "dispatcher"
logger = std_logging.getLogger(__name__)
DEPENDENCY_ERRORS = (BotoCoreError, ClientError, Error)
ERROR_BACKOFF_SECONDS = 1


def _tolerance() -> Decimal:
    return env_ratio("COMPLIANCE_TOLERANCE", "0.05", Decimal)


def _control_event_settings() -> dict:
    stream = env("CONTROL_EVENTS_STREAM", required=True)
    if any(char in stream for char in ">*. /\\\t\r\n"):
        raise ConfigError("invalid CONTROL_EVENTS_STREAM")
    max_age = env_duration("CONTROL_EVENTS_MAX_AGE", "168h")
    if max_age < 1:
        raise ConfigError("CONTROL_EVENTS_MAX_AGE must be positive")
    max_bytes = positive_size("CONTROL_EVENTS_MAX_BYTES", "1GiB")
    validate_nats_url(env("NATS_URL", required=True))
    # One connection holds the leader lock and the relay needs another.
    if env_int("DB_POOL_MAX", 10) < 2:
        raise ConfigError("DB_POOL_MAX must be at least 2")
    return {"stream": stream, "max_age": max_age, "max_bytes": max_bytes}


async def _postgres_ready(pool, leader: Leader) -> bool:
    if pool.max_size > 1:
        return await db.ping(pool)
    if (held := await leader.ping()) is not None:
        return held
    try:
        async with pool.connection(timeout=0.5) as conn, conn.transaction():
            await conn.execute("SET LOCAL statement_timeout = '1s'")
            await conn.execute("SELECT 1")
        return True
    except PoolTimeout:
        if (held := await leader.ping()) is not None:
            return held
        return False


async def _renew(stop, requested, dispatcher):
    interval = dispatcher.lease.renew_interval / 2
    while not stop.is_set():
        requested.clear()
        delay = interval
        dispatcher.lease.last_attempt_at = dispatcher.lease.clock()
        try:
            await dispatcher.renew_lease()
        except DEPENDENCY_ERRORS as error:
            logger.warning("Lease renewal failed (%s)", type(error).__name__)
            delay = ERROR_BACKOFF_SECONDS
        try:
            await asyncio.wait_for(requested.wait(), timeout=delay)
        except TimeoutError:
            pass


async def _watch_fence(stop, dispatcher):
    while not stop.is_set():
        try:
            await dispatcher.fence_if_stale()
        except Error as error:
            logger.warning("Fence publication failed (%s)", type(error).__name__)
        try:
            await asyncio.wait_for(stop.wait(), timeout=0.1)
        except TimeoutError:
            pass


async def _drain_sqs(stop, sqs, leader, dispatcher, interval):
    """Long-poll SQS beside the dispatch loop so a 20s receive never delays dispatch."""
    while not stop.is_set():
        delay = 0
        try:
            if leader.generation is None or not (await dispatcher.active_lease()).active:
                delay = interval
            else:
                drain = asyncio.create_task(
                    sqs.drain_once(leader.transaction, dispatcher.active_lease)
                )
                stopping = asyncio.create_task(stop.wait())
                await asyncio.wait({drain, stopping}, return_when=asyncio.FIRST_COMPLETED)
                stopping.cancel()
                if not drain.done():
                    # Undeleted messages return after the queue's visibility timeout.
                    drain.cancel()
                    await asyncio.gather(drain, return_exceptions=True)
                    return
                if not drain.result():
                    delay = ERROR_BACKOFF_SECONDS
        except DEPENDENCY_ERRORS as error:
            logger.warning("SQS drain cycle failed (%s)", type(error).__name__)
            delay = ERROR_BACKOFF_SECONDS
        if delay:
            await _pause(stop, delay)


async def _pause(stop, delay):
    try:
        await asyncio.wait_for(stop.wait(), timeout=delay)
    except TimeoutError:
        pass


async def serve(stop: asyncio.Event, cfg: CommonConfig) -> None:
    if not cfg.instance_id:
        raise ConfigError("INSTANCE_ID must not be empty")
    gateway = env("PLANT_GATEWAY_URL", required=True)
    timeout = env_int("COMMAND_TIMEOUT_SECONDS", 10)
    interval = env_int("DISPATCH_POLL_SECONDS", 1)
    if timeout < 1:
        raise ConfigError("COMMAND_TIMEOUT_SECONDS must be positive")
    if interval < 1:
        raise ConfigError("DISPATCH_POLL_SECONDS must be positive")
    grace = env_int("COMPLIANCE_GRACE_SECONDS", 120)
    allocation_age = env_duration(
        "ALLOCATION_STATE_MAX_AGE", "120s", units_hint="such as 120s"
    )
    allocation_mode = env("ALLOCATION_MODE", "proportional")
    if allocation_mode not in {"proportional", "ranking"}:
        raise ConfigError("ALLOCATION_MODE must be proportional or ranking")
    abnormal_lookback = env_duration("RANKING_ABNORMAL_LOOKBACK", "15m")
    tolerance = _tolerance()
    control_events = parse_bool(
        "CONTROL_EVENTS_ENABLED", env("CONTROL_EVENTS_ENABLED", "false")
    )
    relay_settings = _control_event_settings() if control_events else None
    lease = Lease.from_env()
    liveness_seconds = (
        positive_int("LEASE_LIVENESS_SECONDS", 20) if lease.table is not None else None
    )
    # One slow attempt takes about 10s of AWS timeouts; a lower limit restarts healthy pods.
    # Deployments with a shorter lease TTL (tests) may go as low as that TTL.
    if liveness_seconds is not None and liveness_seconds < (floor := min(15, lease.ttl_seconds)):
        raise ConfigError(f"LEASE_LIVENESS_SECONDS must be at least {floor}")
    logging.setup(SERVICE, cfg)
    meter = obs.setup(SERVICE, cfg)
    sqs = None
    if queue_url := env("SQS_QUEUE_URL"):
        endpoint_url = env("SQS_ENDPOINT") or None
        client = boto3.client("sqs", endpoint_url=endpoint_url, config=AWS_CONFIG)
        receiver = boto3.client("sqs", endpoint_url=endpoint_url, config=SQS_CONFIG)
        sqs = SQSDrain(
            client,
            queue_url,
            meter.create_counter("jammy_dispatcher_sqs"),
            receiver=receiver,
            control_events=control_events,
            site_id=cfg.site_id,
        )

    pool = await db.pool(cfg, workers=1)
    leader = Leader(pool, holder=cfg.instance_id)
    leader_gauge = meter.create_gauge("jammy_dispatcher_is_leader")
    lease_gauge = meter.create_gauge("jammy_dispatcher_lease_active")

    checks = {"postgres": lambda: _postgres_ready(pool, leader), "lease": lease.ready}
    if sqs is not None:
        checks["sqs"] = sqs.ready
    if liveness_seconds is None:
        admin = AdminServer(cfg.admin_port, checks)
    else:
        admin = AdminServer(
            cfg.admin_port,
            checks,
            is_live=lambda: lease.clock() - lease.last_attempt_at <= liveness_seconds,
        )
    renew_requested = asyncio.Event()

    async def watch_shutdown():
        await stop.wait()
        admin.set_draining()
        renew_requested.set()

    try:
        await admin.start()
        async with httpx.AsyncClient() as http:
            dispatcher = Dispatcher(
                http,
                gateway,
                leader,
                lease,
                command_timeout=timeout,
                allocation_max_age=allocation_age,
                allocation_mode=allocation_mode,
                abnormal_lookback=abnormal_lookback,
                meter=meter,
                site_id=cfg.site_id,
                control_events=control_events,
            )
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(watch_shutdown())
                if relay_settings is not None:
                    relay = ControlEventRelay(
                        pool,
                        dispatcher.active_lease,
                        counter=meter.create_counter("jammy_dispatcher_control_events"),
                        backlog=meter.create_gauge(
                            "jammy_dispatcher_control_events_backlog"
                        ),
                        **relay_settings,
                    )
                    tasks.create_task(relay.run(stop, cfg))
                if lease.table is not None:
                    tasks.create_task(_renew(stop, renew_requested, dispatcher))
                    tasks.create_task(_watch_fence(stop, dispatcher))
                if sqs is not None:
                    tasks.create_task(_drain_sqs(stop, sqs, leader, dispatcher, interval))
                while not stop.is_set():
                    delay = interval
                    is_leader = False
                    lease_active = False
                    try:
                        previous_generation = leader.generation
                        if (generation := await leader.try_acquire()) is not None:
                            is_leader = True
                            if generation != previous_generation:
                                renew_requested.set()
                            lease_active = (
                                (await dispatcher.active_lease()).active
                                and not stop.is_set()
                            )
                            if lease_active:
                                if not stop.is_set():
                                    await dispatcher.dispatch_one()
                                lease_active = (await dispatcher.active_lease()).active
                                if lease_active:
                                    await dispatcher.expire()
                                    if allocation_mode == "ranking":
                                        await dispatcher.refresh_ranking()
                                    async with leader.transaction() as conn:
                                        await check_compliance(
                                            conn,
                                            grace_seconds=grace,
                                            tolerance=tolerance,
                                        )
                    except DEPENDENCY_ERRORS as error:
                        logger.warning(
                            "Dispatch cycle failed (%s)", type(error).__name__
                        )
                        is_leader = False
                        lease_active = False
                        await leader.release()
                        delay = ERROR_BACKOFF_SECONDS
                    leader_gauge.set(1 if is_leader else 0)
                    lease_gauge.set(1 if lease_active else 0)
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=delay)
                    except TimeoutError:
                        pass
    finally:
        await admin.close()
        await leader.release()
        await pool.close()


@config_error_exit
def main() -> None:
    cfg = CommonConfig.from_env()
    lifecycle.run(lambda stop: serve(stop, cfg), cfg)


if __name__ == "__main__":
    main()

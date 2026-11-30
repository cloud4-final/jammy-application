"""Archive JetStream or closed PostgreSQL partitions to the B1 handoff layout."""

import asyncio
import logging
from contextlib import suppress
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import psycopg
from archiver.export_db import DbArchive
from archiver.parquet_writer import ObjectStore
from archiver.seal import Catalog
from archiver.source_jetstream import JetStreamArchive
from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import BotoCoreError, ClientError
from jammy_common import db, lifecycle, nats, obs, s3
from jammy_common.admin import AdminServer
from jammy_common.config import (
    CommonConfig,
    ConfigError,
    config_error_exit,
    env,
    env_duration,
    parse_list,
    parse_size,
    positive_int,
    validate_database_url,
    validate_nats_url,
)
from jammy_common.logging import setup as setup_logging
from nats.errors import Error as NatsError
from opentelemetry import trace

LOGGER = logging.getLogger(__name__)
MAX_DURATION_SECONDS = (2**63 - 1) // 10**9  # Go time.Duration is signed nanoseconds.
RETRY_ERRORS = (
    BotoCoreError,
    ClientError,
    S3UploadFailedError,
    NatsError,
    psycopg.Error,
    OSError,
)


@dataclass(frozen=True)
class ArchiveConfig:
    common: CommonConfig
    consumer: str
    streams: tuple[str, ...]
    bucket: str
    stage: Path
    flush_seconds: int
    flush_bytes: int
    level: int
    bandwidth: int
    ack_wait: int
    lateness: timedelta
    s3_prefix: str = ""

    @classmethod
    def from_env(cls):
        common = CommonConfig.from_env()
        streams = ()
        if common.pipeline_mode == "jetstream":
            validate_nats_url(env("NATS_URL", required=True))
            streams = tuple(
                parse_list("NATS_STREAMS", env("NATS_STREAMS", required=True), unique=True)
            )
        else:
            validate_database_url(env("DATABASE_URL", required=True))
            db.worker_pool_limits(1, 0)
        seconds = env_duration("SEAL_LATENESS", "10m")
        flush_bytes = parse_size("ARCHIVE_FLUSH_BYTES", env("ARCHIVE_FLUSH_BYTES", "64MiB"))
        if not flush_bytes:
            raise ConfigError("ARCHIVE_FLUSH_BYTES must be positive")
        flush_seconds = positive_int("ARCHIVE_FLUSH_SECONDS", 10)
        if flush_seconds > MAX_DURATION_SECONDS:
            raise ConfigError("ARCHIVE_FLUSH_SECONDS is too large")
        ack_wait = positive_int("ACK_WAIT_SECONDS", flush_seconds * 3 + 60)
        if ack_wait > MAX_DURATION_SECONDS:
            raise ConfigError("ACK_WAIT_SECONDS is too large")
        if seconds > MAX_DURATION_SECONDS:
            raise ConfigError("SEAL_LATENESS is too large")
        level = positive_int("ARCHIVE_ZSTD_LEVEL", 1)
        if level > 22:
            raise ConfigError("ARCHIVE_ZSTD_LEVEL must be in 1..22")
        return cls(
            common,
            env("CONSUMER_NAME", "archiver", required=True),
            streams,
            env("S3_BUCKET", required=True),
            Path(env("STAGE_DIR", "/stage", required=True)),
            flush_seconds,
            flush_bytes,
            level,
            parse_size("ARCHIVE_MAX_UPLOAD_BPS", env("ARCHIVE_MAX_UPLOAD_BPS", "0")),
            ack_wait,
            timedelta(seconds=seconds),
            s3.prefix(),
        )


class Archiver:
    def __init__(self, config, store, meter):
        self.config = config
        self.store = store
        self.catalog = Catalog(
            store, config.lateness, s3_prefix=getattr(config, "s3_prefix", "")
        )
        self.restored = False
        self.client = None
        self.pool = None
        self.streams = []
        self.backlog = meter.create_gauge("jammy_archiver_unacked_messages")
        self.backlog.set(0)
        self.pending = {}

    async def is_ready(self):
        if not self.restored:
            return False
        try:
            async with asyncio.timeout(1):
                await asyncio.to_thread(self.store.ready)
                if self.config.streams:
                    return (
                        bool(self.streams)
                        and all(source.subscription is not None for source in self.streams)
                        and await nats.check_streams(self.client, self.config.streams)
                    )
                return await db.ping(self.pool)
        except TimeoutError:
            return False

    def observe(self, stream, pending):
        self.pending[stream] = pending
        self.backlog.set(sum(self.pending.values()))

    async def restore(self, stop):
        while not stop.is_set():
            try:
                await asyncio.to_thread(self.store.ready)
                await asyncio.to_thread(self.catalog.restore)
                self.restored = True
                return True
            except RETRY_ERRORS as error:
                LOGGER.warning("Archive catalog will retry (%s)", type(error).__name__)
                await asyncio.sleep(1)
        return False

    async def consume(self, stop, source):
        while not stop.is_set():
            if not self.client.is_connected:
                await asyncio.sleep(1)
                continue
            try:
                await source.prepare()
                if not await source.poll():
                    await asyncio.sleep(0.2)
            except RETRY_ERRORS as error:
                if isinstance(error, NatsError):
                    await source.reset()
                LOGGER.warning(
                    "Archive stream will retry (%s): %s", type(error).__name__, error
                )
                await asyncio.sleep(1)
        while True:
            try:
                await source.drain()
                return
            except RETRY_ERRORS as error:
                LOGGER.warning(
                    "Shutdown archive flush will retry (%s)", type(error).__name__
                )
                await asyncio.sleep(1)

    async def export(self, stop):
        source = DbArchive(
            self.pool,
            self.store,
            self.catalog,
            s3_prefix=getattr(self.config, "s3_prefix", ""),
        )
        tracer = trace.get_tracer("jammy.archiver")
        while not stop.is_set():
            exported = False
            retry = False
            with tracer.start_as_current_span("archive.export") as span:
                try:
                    exported = await source.poll()
                except RETRY_ERRORS as error:
                    span.record_exception(error)
                    span.set_status(trace.StatusCode.ERROR)
                    LOGGER.warning("Archive export will retry (%s)", type(error).__name__)
                    retry = True
            if retry:
                await asyncio.sleep(1)
            elif not exported:
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        stop.wait(), timeout=self.config.flush_seconds
                    )

    async def run(self, stop):
        cfg = self.config
        if cfg.streams:
            self.client = await nats.connect_until_stop(cfg.common, stop)
            if self.client is None:
                return
        else:
            self.pool = await db.pool(cfg.common, workers=1)
        try:
            if not await self.restore(stop):
                return
            if self.pool is not None:
                await self.export(stop)
                return
            persist_lock = asyncio.Lock()
            self.streams = [
                JetStreamArchive(
                    self.client,
                    cfg,
                    self.store,
                    self.catalog,
                    self.observe,
                    stream=stream,
                    persist_lock=persist_lock,
                )
                for stream in cfg.streams
            ]
            async with asyncio.TaskGroup() as tasks:
                for source in self.streams:
                    tasks.create_task(self.consume(stop, source))
        finally:
            if self.client is not None:
                await self.client.close()
            if self.pool is not None:
                await self.pool.close()


async def serve(config, stop):
    setup_logging("archiver", config.common)
    config.stage.mkdir(parents=True, exist_ok=True)
    for previous in config.stage.glob("jammy-archive-*.parquet"):
        if previous.is_file():
            previous.unlink()
    meter = obs.setup("archiver", config.common)
    store = ObjectStore(
        s3.client(config.common),
        config.bucket,
        config.stage,
        config.level,
        config.bandwidth,
        meter,
    )
    service = Archiver(config, store, meter)
    admin = AdminServer(config.common.admin_port, {"archive": service.is_ready})
    await admin.start()
    worker = asyncio.create_task(service.run(stop))
    stopping = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait({worker, stopping}, return_when=asyncio.FIRST_COMPLETED)
        admin.set_draining()
        await worker
    finally:
        stopping.cancel()
        await admin.close()


@config_error_exit
def main() -> None:
    config = ArchiveConfig.from_env()
    lifecycle.run(lambda stop: serve(config, stop), config.common)


if __name__ == "__main__":
    main()

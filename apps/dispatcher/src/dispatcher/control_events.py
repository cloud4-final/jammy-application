"""Publish committed control events from the outbox to JetStream."""

import asyncio
import json
import logging
from time import monotonic

from jammy_common.nats import connect_until_stop
from nats.js.api import DiscardPolicy, StorageType, StoreCompression, StreamConfig
from nats.js.errors import NotFoundError
from psycopg.rows import dict_row

BATCH = 100
PURGE_INTERVAL_SECONDS = 600
INTERVAL_SECONDS = 1
CONNECT_TIMEOUT_SECONDS = 5
logger = logging.getLogger(__name__)


def envelope(row: dict) -> dict:
    return {"schema_version": 1, **row}


class ControlEventRelay:
    def __init__(
        self, pool, active_lease, *, stream, max_age, max_bytes, counter, backlog,
        clock=monotonic,
    ):
        self.pool = pool
        self.active_lease = active_lease
        self.stream = stream
        self.max_age = max_age
        self.max_bytes = max_bytes
        self.counter = counter
        self.backlog = backlog
        self.clock = clock
        self._purge_at = clock()

    async def prepare(self, js) -> None:
        config = StreamConfig(
            name=self.stream,
            subjects=[f"jammy.control.{self.stream}.>"],
            max_age=self.max_age,
            max_bytes=self.max_bytes,
            discard=DiscardPolicy.NEW,
            storage=StorageType.FILE,
            compression=StoreCompression.NONE,
            num_replicas=1,
            duplicate_window=120,
        )
        try:
            await js.stream_info(self.stream)
        except NotFoundError:
            await js.add_stream(config)
        else:
            await js.update_stream(config)

    async def refresh_backlog(self) -> None:
        async with self.pool.connection(timeout=1) as conn:
            cursor = await conn.execute(
                "SELECT count(*) FROM jammy.control_events WHERE published_at IS NULL"
            )
            self.backlog.set((await cursor.fetchone())[0])

    async def publish_once(self, js) -> bool:
        """Publish one batch and report whether more rows may be waiting."""
        await self.refresh_backlog()
        if not (await self.active_lease()).active:
            return False
        if self.clock() >= self._purge_at:
            await self.purge()
            self._purge_at = self.clock() + PURGE_INTERVAL_SECONDS

        async with (
            self.pool.connection(timeout=1) as conn,
            conn.cursor(row_factory=dict_row) as cursor,
        ):
            await cursor.execute(
                """
                SELECT event_id::text, seq, event_type, site_id,
                       jammy.rfc3339_ms(occurred_at) AS occurred_at,
                       instruction_id, generation, epoch, data
                FROM jammy.control_events
                WHERE published_at IS NULL ORDER BY seq LIMIT %s
                """,
                (BATCH,),
            )
            rows = await cursor.fetchall()

        published = []
        try:
            for row in rows:
                if not (await self.active_lease()).active:
                    return False
                await js.publish(
                    f"jammy.control.{self.stream}.{row['event_type']}",
                    json.dumps(envelope(row), separators=(",", ":")).encode(),
                    headers={
                        "Nats-Msg-Id": row["event_id"],
                        "Content-Type": "application/json",
                        "Jammy-Event-Type": row["event_type"],
                    },
                    stream=self.stream,
                    timeout=2,
                )
                published.append(row["seq"])
        finally:
            # Rows acknowledged before a failure must not wait for the whole batch.
            if published:
                await self._mark(published)
                self.counter.add(len(published), {"result": "published"})
        return len(rows) == BATCH

    async def _mark(self, seqs) -> None:
        async with self.pool.connection(timeout=1) as conn:
            await conn.execute(
                "UPDATE jammy.control_events SET published_at = now() WHERE seq = ANY(%s)",
                (seqs,),
            )

    async def purge(self) -> None:
        async with self.pool.connection(timeout=1) as conn:
            await conn.execute(
                "DELETE FROM jammy.control_events "
                "WHERE published_at < now() - interval '7 days'"
            )

    async def run(self, stop: asyncio.Event, cfg) -> None:
        """Retry every failure here so that NATS never stops dispatching."""
        client = None
        prepared = False
        try:
            while not stop.is_set():
                delay = INTERVAL_SECONDS
                try:
                    if client is None:
                        # Keep backlog and error metrics live while NATS is down.
                        await self.refresh_backlog()
                        async with asyncio.timeout(CONNECT_TIMEOUT_SECONDS):
                            client = await connect_until_stop(cfg, stop)
                        if client is None:
                            return
                    js = client.jetstream()
                    if not prepared:
                        await self.prepare(js)
                        prepared = True
                    if await self.publish_once(js):
                        delay = 0
                except Exception as error:  # noqa: BLE001 - Rows stay in the outbox for retry.
                    prepared = False
                    self.counter.add(1, {"result": "error"})
                    logger.warning("Control event relay failed (%s)", type(error).__name__)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=delay)
                except TimeoutError:
                    pass
        finally:
            if client is not None:
                await client.close()

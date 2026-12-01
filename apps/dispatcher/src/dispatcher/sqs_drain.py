"""Commit SQS instructions before acknowledging their queue receipts."""

import asyncio
import hashlib
import json
import logging
import threading
import time

from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from jammy_common.instructions import Instruction
from psycopg import Error
from pydantic import ValidationError

logger = logging.getLogger(__name__)
# Receive rule agreed with the AWS side (SQS command queue, section 3).
WAIT_SECONDS = 20
VALID_UNTIL = "valid_until"
# The read timeout must outlast the long poll, or every empty receive fails.
SQS_CONFIG = Config(
    connect_timeout=2, read_timeout=WAIT_SECONDS + 5, retries={"total_max_attempts": 1}
)


class SQSDrain:
    def __init__(
        self, client, url, counter, *, receiver=None, control_events=False, site_id="",
        wait_seconds=WAIT_SECONDS,
    ):
        self.client, self.receiver = client, receiver or client
        self.url, self.counter = url, counter
        self.control_events, self.site_id = control_events, site_id
        self.wait_seconds = wait_seconds

    async def ready(self) -> bool:
        try:
            async with asyncio.timeout(1):
                await asyncio.to_thread(
                    self.client.get_queue_attributes,
                    QueueUrl=self.url,
                    AttributeNames=["QueueArn"],
                )
        except TimeoutError:
            return False
        return True

    async def drain_once(self, transaction, active) -> bool:
        if not (await active()).active:
            return True
        try:
            response = await self._receive()
        except (BotoCoreError, ClientError) as error:
            self._count_error(error)
            return False

        messages = response.get("Messages", [])
        succeeded = True
        release_from = None
        for index, message in enumerate(messages):
            if not (await active()).active:
                release_from = index
                break
            try:
                if _router_expired(message):
                    result = "expired"
                    logger.warning(
                        "Discarded expired SQS instruction %s", _instruction_id(message["Body"])
                    )
                else:
                    result = await self._insert(transaction, message["Body"].encode())
                if result in {"inserted", "duplicate", "expired"}:
                    if not (await active()).active:
                        release_from = index
                        break
                    await asyncio.to_thread(
                        self.client.delete_message,
                        QueueUrl=self.url,
                        ReceiptHandle=message["ReceiptHandle"],
                    )
                self.counter.add(1, {"result": result})
            except (BotoCoreError, ClientError, Error) as error:
                self._count_error(error)
                succeeded = False
                release_from = index
                break
        if release_from is not None:
            await self._release_messages(messages[release_from:])
        return succeeded

    async def _release_messages(self, messages) -> None:
        for offset in range(0, len(messages), 10):
            entries = [
                {
                    "Id": str(index),
                    "ReceiptHandle": message["ReceiptHandle"],
                    "VisibilityTimeout": 0,
                }
                for index, message in enumerate(messages[offset : offset + 10])
            ]
            try:
                await asyncio.to_thread(
                    self.client.change_message_visibility_batch,
                    QueueUrl=self.url,
                    Entries=entries,
                )
            except (BotoCoreError, ClientError) as error:
                logger.warning("SQS visibility reset failed (%s)", type(error).__name__)

    async def _receive(self):
        # A daemon thread: shutdown must not wait for a 20s long poll to return.
        # Messages received after cancellation stay undeleted and reappear later.
        loop = asyncio.get_running_loop()
        future = loop.create_future()

        def run():
            try:
                outcome = future.set_result, self.receiver.receive_message(
                    QueueUrl=self.url,
                    MaxNumberOfMessages=10,
                    WaitTimeSeconds=self.wait_seconds,
                    MessageAttributeNames=[VALID_UNTIL],
                )
            except BaseException as error:  # noqa: BLE001 - Re-raised in the awaiting task.
                outcome = future.set_exception, error

            def deliver():
                if not future.done():
                    outcome[0](outcome[1])

            try:
                loop.call_soon_threadsafe(deliver)
            except RuntimeError:
                pass  # The event loop already closed during shutdown.

        threading.Thread(target=run, name="sqs-receive", daemon=True).start()
        return await future

    async def _insert(self, transaction, body):
        try:
            instruction = Instruction.model_validate_json(body)
        except ValidationError:
            return "invalid"
        if "\0" in instruction.instruction_id or any(
            "\0" in key for key in (instruction.routing_keys or ())
        ):
            return "invalid"

        digest = hashlib.sha256(body).hexdigest()
        async with transaction() as conn:
            cursor = await conn.execute(
                """
                WITH inserted AS (
                    INSERT INTO jammy.instructions
                        (instruction_id,body,body_sha256,target_reduction_kw,valid_from,valid_until,status,source)
                    VALUES (
                        %s, %s, %s, %s, %s, %s,
                        CASE WHEN %s <= clock_timestamp() THEN 'expired' ELSE 'accepted' END,
                        'sqs'
                    )
                    ON CONFLICT (instruction_id) DO NOTHING RETURNING *
                ), event AS (
                    INSERT INTO jammy.control_events (event_type, site_id, instruction_id, data)
                    SELECT 'instruction.received', %s, instruction_id,
                        jsonb_build_object(
                            'status', status, 'source', source,
                            'target_reduction_kw', target_reduction_kw::text,
                            'valid_from', jammy.rfc3339_ms(valid_from),
                            'valid_until', jammy.rfc3339_ms(valid_until),
                            'routing_keys', %s::text[], 'body_sha256', body_sha256
                        )
                    FROM inserted WHERE %s
                )
                SELECT instruction_id FROM inserted
                """,
                (
                    instruction.instruction_id,
                    body,
                    digest,
                    instruction.target_reduction_kw,
                    instruction.valid_from,
                    instruction.valid_until,
                    instruction.valid_until,
                    self.site_id,
                    None if instruction.routing_keys is None else list(instruction.routing_keys),
                    self.control_events,
                ),
            )
            if await cursor.fetchone() is not None:
                return "inserted"
            cursor = await conn.execute(
                "SELECT body_sha256 FROM jammy.instructions WHERE instruction_id = %s",
                (instruction.instruction_id,),
            )
            row = await cursor.fetchone()
            if row != (digest,):
                return "conflict"
            await conn.execute(
                """
                WITH target AS (
                    SELECT instruction_id, status FROM jammy.instructions
                    WHERE instruction_id = %s AND status IN ('accepted', 'dispatching')
                      AND valid_until <= clock_timestamp()
                    FOR UPDATE
                ), updated AS (
                    UPDATE jammy.instructions AS i SET status = 'expired'
                    FROM target WHERE i.instruction_id = target.instruction_id
                    RETURNING i.instruction_id, target.status AS previous_status
                )
                INSERT INTO jammy.control_events (event_type, site_id, instruction_id, data)
                SELECT 'instruction.status', %s, instruction_id,
                    jsonb_build_object('status', 'expired', 'previous_status', previous_status)
                FROM updated WHERE %s
                """,
                (instruction.instruction_id, self.site_id, self.control_events),
            )
            return "duplicate"

    def _count_error(self, error):
        self.counter.add(1, {"result": "error"})
        logger.warning("SQS drain failed (%s)", type(error).__name__)


def _router_expired(message) -> bool:
    """The command router stamps valid_until (Unix seconds) when it queues a command."""
    attribute = (message.get("MessageAttributes") or {}).get(VALID_UNTIL) or {}
    try:
        return float(attribute["StringValue"]) < time.time()
    except (KeyError, TypeError, ValueError):
        return False


def _instruction_id(body: str) -> str:
    try:
        return repr(str(json.loads(body)["instruction_id"]))
    except (TypeError, ValueError, KeyError):
        return "(unreadable body)"

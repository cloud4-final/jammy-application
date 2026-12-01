"""Commit SQS instructions before acknowledging their queue receipts."""

import asyncio
import hashlib
import logging

from botocore.exceptions import BotoCoreError, ClientError
from jammy_common.instructions import Instruction
from psycopg import Error
from pydantic import ValidationError

logger = logging.getLogger(__name__)


class SQSDrain:
    def __init__(self, client, url, counter, *, control_events=False, site_id=""):
        self.client, self.url, self.counter = client, url, counter
        self.control_events, self.site_id = control_events, site_id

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
            response = await asyncio.to_thread(
                self.client.receive_message,
                QueueUrl=self.url,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=0,
            )
        except (BotoCoreError, ClientError) as error:
            self._count_error(error)
            return False

        succeeded = True
        for message in response.get("Messages", []):
            if not (await active()).active:
                break
            try:
                result = await self._insert(transaction, message["Body"].encode())
                if result in {"inserted", "duplicate"}:
                    if not (await active()).active:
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
        return succeeded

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

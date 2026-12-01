"""Persist and retrieve instructions and their command history."""

import hashlib

from jammy_common.instructions import Instruction
from jammy_common.write_fence import Fence, write_connection
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool


class ConflictError(Exception):
    """The same instruction ID was used with a different body."""


class StaleEpochError(Exception):
    """The submitted epoch is below the local site's current lease epoch."""


async def submit(
    pool: AsyncConnectionPool, instruction: Instruction, body: bytes | bytearray,
    *, site_id: str, lease_epoch: int | None, events: bool = False,
    fence: Fence | None = None,
) -> tuple[dict, bool]:
    body_hash = hashlib.sha256(body).hexdigest()
    async with (
        write_connection(pool, fence, timeout=2) as conn,
        conn.cursor(row_factory=dict_row) as cursor,
    ):
        if lease_epoch is not None:
            await cursor.execute(
                "SELECT epoch FROM jammy.site_lease_state WHERE site_id = %s FOR SHARE",
                (site_id,),
            )
            state = await cursor.fetchone()
            if state is not None and lease_epoch < state["epoch"]:
                raise StaleEpochError
        await cursor.execute(
            """
            WITH context AS (
                SELECT %s::text AS site_id, %s::boolean AS events, %s::text[] AS routing_keys
            ), inserted AS (
                INSERT INTO jammy.instructions (
                    instruction_id, body, body_sha256, target_reduction_kw,
                    valid_from, valid_until, status, source, lease_epoch
                )
                VALUES (%s, %s, %s, %s, %s, %s, 'accepted', 'https', %s)
                ON CONFLICT (instruction_id) DO NOTHING
                RETURNING *
            ), event AS (
                INSERT INTO jammy.control_events (event_type, site_id, instruction_id, epoch, data)
                SELECT 'instruction.received', site_id, instruction_id, lease_epoch,
                       jsonb_build_object(
                           'status', status, 'source', source,
                           'target_reduction_kw', target_reduction_kw::text,
                           'valid_from', jammy.rfc3339_ms(valid_from),
                           'valid_until', jammy.rfc3339_ms(valid_until),
                           'routing_keys', routing_keys, 'body_sha256', body_sha256
                       )
                FROM inserted, context WHERE events
            )
            SELECT instruction_id, status, received_at FROM inserted
            """,
            (
                site_id, events,
                None if instruction.routing_keys is None else list(instruction.routing_keys),
                instruction.instruction_id, body, body_hash, instruction.target_reduction_kw,
                instruction.valid_from, instruction.valid_until, lease_epoch,
            ),
        )
        if receipt := await cursor.fetchone():
            return receipt, True
        await cursor.execute(
            """
            SELECT instruction_id, status, received_at, body_sha256
            FROM jammy.instructions WHERE instruction_id = %s
            """,
            (instruction.instruction_id,),
        )
        receipt = await cursor.fetchone()
        if receipt is None or receipt.pop("body_sha256") != body_hash:
            raise ConflictError
        return receipt, False


async def detail(pool: AsyncConnectionPool, instruction_id: str) -> dict | None:
    async with pool.connection(timeout=2) as conn, conn.cursor(row_factory=dict_row) as cursor:
        # Read the instruction and commands from the same committed snapshot.
        await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        await cursor.execute(
            """
            SELECT instruction_id, status, received_at, target_reduction_kw, valid_from, valid_until
            FROM jammy.instructions WHERE instruction_id = %s
            """,
            (instruction_id,),
        )
        instruction = await cursor.fetchone()
        if instruction is None:
            return None
        await cursor.execute(
            """
            SELECT command_id, asset_id, reduction_kw, status, generation, epoch, sent_at, acked_at
            FROM jammy.commands WHERE instruction_id = %s ORDER BY asset_id
            """,
            (instruction_id,),
        )
        instruction["commands"] = await cursor.fetchall()
        return instruction

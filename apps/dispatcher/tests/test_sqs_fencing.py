import asyncio
import json
import threading
import time
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest
from botocore.exceptions import ClientError
from dispatcher import sqs_drain
from dispatcher.lease import LeaseState
from dispatcher.sqs_drain import SQSDrain
from psycopg import Error as PsycopgError


def test_fifo_drain_only_receives_as_holder_and_deletes_after_committing_expired():
    async def exercise():
        trace = []
        client = Mock()
        body = json.dumps({
            "instruction_id": "expired",
            "target_reduction_kw": "12.500",
            "valid_from": "2026-11-23T01:00:00Z",
            "valid_until": "2026-11-23T02:00:00Z",
        })
        client.receive_message.return_value = {
            "Messages": [{"Body": body, "ReceiptHandle": "receipt"}]
        }
        client.delete_message.side_effect = lambda **kwargs: trace.append("delete")
        conn = AsyncMock()
        conn.execute.return_value.fetchone.return_value = ("expired",)
        active = AsyncMock(return_value=LeaseState(False, 1))
        url = "https://queue.example/instructions.fifo"
        drain = SQSDrain(client, url, Mock())

        @asynccontextmanager
        async def transaction():
            yield conn
            trace.append("commit")

        assert await drain.drain_once(transaction, active)
        client.receive_message.assert_not_called()

        active.side_effect = [LeaseState(True, 1), LeaseState(False, 1)]
        assert await drain.drain_once(transaction, active)
        conn.execute.assert_not_awaited()
        client.delete_message.assert_not_called()

        active.side_effect = None
        active.return_value = LeaseState(True, 1)
        assert await drain.drain_once(transaction, active)
        assert trace == ["commit", "delete"]
        sql, params = conn.execute.await_args.args
        assert "expired" in sql and "valid_until" in sql
        assert params[0] == "expired"
        client.receive_message.assert_called_with(
            QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=20,
            MessageAttributeNames=["valid_until"],
        )
        client.delete_message.assert_called_once_with(QueueUrl=url, ReceiptHandle="receipt")

        active.side_effect = [LeaseState(True, 1), LeaseState(True, 1), LeaseState(False, 1)]
        client.delete_message.reset_mock()
        assert await drain.drain_once(transaction, active)
        assert trace == ["commit", "delete", "commit"]
        client.delete_message.assert_not_called()

    asyncio.run(exercise())


def test_sqs_drain_treats_nul_bytes_as_invalid_without_querying_postgres():
    async def exercise():
        for payload in (
            {
                "instruction_id": "bad\0id",
                "target_reduction_kw": "12.500",
                "valid_from": "2026-11-23T01:00:00Z",
                "valid_until": "2026-11-23T02:00:00Z",
            },
            {
                "instruction_id": "ok-id",
                "target_reduction_kw": "12.500",
                "valid_from": "2026-11-23T01:00:00Z",
                "valid_until": "2026-11-23T02:00:00Z",
                "routing_keys": ["solar\0-1"],
            },
        ):
            client = Mock()
            client.receive_message.return_value = {
                "Messages": [{"Body": json.dumps(payload), "ReceiptHandle": "receipt"}]
            }
            conn = AsyncMock()
            counter = Mock()
            drain = SQSDrain(client, "https://queue.example/instructions", counter)

            @asynccontextmanager
            async def transaction(db_conn=conn):
                yield db_conn

            assert await drain.drain_once(transaction, AsyncMock(return_value=LeaseState(True, 1)))
            conn.execute.assert_not_awaited()
            client.delete_message.assert_not_called()
            counter.add.assert_called_once_with(1, {"result": "invalid"})

    asyncio.run(exercise())


def test_sqs_drain_discards_messages_past_the_router_valid_until():
    async def exercise():
        now = int(time.time())
        payload = {
            "instruction_id": "router-expired",
            "target_reduction_kw": "12.500",
            "valid_from": "2026-11-23T01:00:00Z",
            "valid_until": "2099-11-23T02:00:00Z",
        }

        def message(valid_until, receipt):
            return {
                "Body": json.dumps(payload),
                "ReceiptHandle": receipt,
                "MessageAttributes": {
                    "valid_until": {"DataType": "Number", "StringValue": str(valid_until)},
                },
            }

        client = Mock()
        client.receive_message.return_value = {
            "Messages": [message(now - 1, "expired"), message(now + 900, "valid")]
        }
        conn = AsyncMock()
        conn.execute.return_value.fetchone.return_value = ("router-expired",)
        counter = Mock()
        drain = SQSDrain(client, "https://queue.example/commands.fifo", counter)

        @asynccontextmanager
        async def transaction():
            yield conn

        assert await drain.drain_once(transaction, AsyncMock(return_value=LeaseState(True, 1)))
        assert [call.kwargs["ReceiptHandle"] for call in client.delete_message.call_args_list] == [
            "expired", "valid",
        ]
        # Only the valid message reaches PostgreSQL.
        assert conn.execute.await_count == 1
        assert [call.args[1] for call in counter.add.call_args_list] == [
            {"result": "expired"}, {"result": "inserted"},
        ]

    asyncio.run(exercise())


def test_sqs_read_timeout_outlasts_the_long_poll():
    assert sqs_drain.SQS_CONFIG.read_timeout > sqs_drain.WAIT_SECONDS


def test_sqs_drain_tolerates_missing_message_attributes():
    assert not sqs_drain._router_expired({"Body": "{}", "MessageAttributes": None})
    assert not sqs_drain._router_expired(
        {"MessageAttributes": {"valid_until": {"StringValue": "soon"}}}
    )


def test_cancelled_long_poll_does_not_block_and_runs_in_a_daemon_thread():
    async def exercise():
        started, release = threading.Event(), threading.Event()
        daemon = []

        class Queue:
            def receive_message(self, **kwargs):
                daemon.append(threading.current_thread().daemon)
                started.set()
                release.wait(5)
                return {"Messages": [{"Body": "{}", "ReceiptHandle": "late"}]}

            def delete_message(self, **kwargs):
                raise AssertionError("a cancelled receive must not delete")

        drain = SQSDrain(Queue(), "u", Mock())
        task = asyncio.create_task(
            drain.drain_once(None, AsyncMock(return_value=LeaseState(True, 1)))
        )
        await asyncio.to_thread(started.wait, 5)
        began = time.monotonic()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert time.monotonic() - began < 1
        assert daemon == [True]
        release.set()
        await asyncio.sleep(0.05)

    asyncio.run(exercise())


def _instruction_body(instruction_id: str) -> str:
    return json.dumps({
        "instruction_id": instruction_id,
        "target_reduction_kw": "12.500",
        "valid_from": "2026-11-23T01:00:00Z",
        "valid_until": "2099-11-23T02:00:00Z",
    })


def test_sqs_drain_uses_receiver_for_long_poll_and_client_for_short_calls():
    async def exercise():
        client, receiver = Mock(), Mock()
        receiver.receive_message.return_value = {
            "Messages": [{"Body": _instruction_body("i-1"), "ReceiptHandle": "rh-1"}]
        }
        conn = AsyncMock()
        conn.execute.return_value.fetchone.return_value = ("i-1",)
        url = "https://queue.example/instructions.fifo"
        drain = SQSDrain(client, url, Mock(), receiver=receiver)

        @asynccontextmanager
        async def transaction():
            yield conn

        assert await drain.ready()
        assert await drain.drain_once(transaction, AsyncMock(return_value=LeaseState(True, 1)))
        receiver.receive_message.assert_called_once()
        client.receive_message.assert_not_called()
        client.delete_message.assert_called_once_with(QueueUrl=url, ReceiptHandle="rh-1")
        receiver.delete_message.assert_not_called()
        client.get_queue_attributes.assert_called_once()
        receiver.get_queue_attributes.assert_not_called()

    asyncio.run(exercise())


def test_sqs_drain_releases_remaining_messages_on_lease_loss():
    async def exercise():
        client = Mock()
        client.receive_message.return_value = {
            "Messages": [
                {"Body": _instruction_body("i-1"), "ReceiptHandle": "rh-1"},
                {"Body": _instruction_body("i-2"), "ReceiptHandle": "rh-2"},
                {"Body": _instruction_body("i-3"), "ReceiptHandle": "rh-3"},
            ]
        }
        conn = AsyncMock()
        conn.execute.return_value.fetchone.return_value = ("i-1",)
        active = AsyncMock(
            side_effect=[
                LeaseState(True, 1),   # before receive
                LeaseState(True, 1),   # before msg 1
                LeaseState(True, 1),   # before delete msg 1
                LeaseState(False, 1),  # before msg 2 -> break
            ]
        )
        url = "https://queue.example/instructions.fifo"
        drain = SQSDrain(client, url, Mock())

        @asynccontextmanager
        async def transaction():
            yield conn

        assert await drain.drain_once(transaction, active)
        client.delete_message.assert_called_once_with(QueueUrl=url, ReceiptHandle="rh-1")
        client.change_message_visibility_batch.assert_called_once_with(
            QueueUrl=url,
            Entries=[
                {"Id": "0", "ReceiptHandle": "rh-2", "VisibilityTimeout": 0},
                {"Id": "1", "ReceiptHandle": "rh-3", "VisibilityTimeout": 0},
            ],
        )

    asyncio.run(exercise())


def test_sqs_drain_stops_on_first_error_and_releases_failed_and_later_messages():
    async def exercise():
        client = Mock()
        client.receive_message.return_value = {
            "Messages": [
                {"Body": _instruction_body("i-1"), "ReceiptHandle": "rh-1"},
                {"Body": _instruction_body("i-2"), "ReceiptHandle": "rh-2"},
            ]
        }
        conn = AsyncMock()
        conn.execute.side_effect = PsycopgError("db down")
        url = "https://queue.example/instructions.fifo"
        drain = SQSDrain(client, url, Mock())

        @asynccontextmanager
        async def transaction():
            yield conn

        assert not await drain.drain_once(
            transaction, AsyncMock(return_value=LeaseState(True, 1))
        )
        client.delete_message.assert_not_called()
        client.change_message_visibility_batch.assert_called_once_with(
            QueueUrl=url,
            Entries=[
                {"Id": "0", "ReceiptHandle": "rh-1", "VisibilityTimeout": 0},
                {"Id": "1", "ReceiptHandle": "rh-2", "VisibilityTimeout": 0},
            ],
        )

    asyncio.run(exercise())


def test_sqs_drain_ignores_visibility_reset_client_error():
    async def exercise():
        client = Mock()
        client.receive_message.return_value = {
            "Messages": [{"Body": _instruction_body("i-1"), "ReceiptHandle": "rh-1"}]
        }
        client.change_message_visibility_batch.side_effect = ClientError(
            {"Error": {"Code": "InternalError", "Message": "boom"}},
            "ChangeMessageVisibilityBatch",
        )
        conn = AsyncMock()
        conn.execute.side_effect = PsycopgError("db down")
        drain = SQSDrain(client, "https://queue.example/instructions.fifo", Mock())

        @asynccontextmanager
        async def transaction():
            yield conn

        assert not await drain.drain_once(
            transaction, AsyncMock(return_value=LeaseState(True, 1))
        )
        client.change_message_visibility_batch.assert_called_once()

    asyncio.run(exercise())

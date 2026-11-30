import asyncio

import httpx
import pytest
import test_dispatch
from dispatcher.leader import Leader
from psycopg_pool import AsyncConnectionPool

postgres = test_dispatch.postgres
dsn = test_dispatch.dsn


async def wait_for_status(client, status):
    async with asyncio.timeout(8):
        while True:
            try:
                if (await client.get("/livez")).status_code == status:
                    return
            except httpx.ConnectError:
                pass
            await asyncio.sleep(0.05)


def test_livez_detects_stalled_renewal_and_recovers_during_aws_errors(dsn):
    async def exercise():
        started = asyncio.Event()
        unblock = asyncio.Event()

        async def aws_error(reader, writer):
            try:
                await reader.readuntil(b"\r\n\r\n")
                started.set()
                await unblock.wait()
                writer.write(b"HTTP/1.1 500 Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        port = test_dispatch.free_port()
        async with (
            await asyncio.start_server(aws_error, "127.0.0.1", 0) as server,
            httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client,
            test_dispatch.dispatcher_process(
                dsn, "http://127.0.0.1:1", port,
                LEASE_MODE="dynamodb", LEASE_TABLE="test", LEASE_AUTO_ACQUIRE="false",
                LEASE_LIVENESS_SECONDS="2", LEASE_RENEW_SECONDS="1",
                LEASE_TTL_SECONDS="2", LEASE_FENCE_SECONDS="1",
                DYNAMODB_ENDPOINT=f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}",
                AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
                AWS_DEFAULT_REGION="ap-northeast-2",
            ),
        ):
            try:
                async with asyncio.timeout(5):
                    await started.wait()
                assert (await client.get("/livez")).status_code == 200
                await wait_for_status(client, 503)
            finally:
                unblock.set()
            await wait_for_status(client, 200)
            for _ in range(30):
                assert (await client.get("/livez")).status_code == 200
                await asyncio.sleep(0.1)

    # The last check covers more than one liveness window during continuous AWS errors.
    asyncio.run(exercise())


@pytest.mark.parametrize("mode", ["dynamodb", "disabled"])
def test_standby_livez_stays_healthy(dsn, mode):
    async def exercise():
        port = test_dispatch.free_port()
        async with (
            AsyncConnectionPool(dsn, open=False) as pool,
            httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client,
        ):
            leader = Leader(pool)
            assert await leader.try_acquire() is not None
            try:
                async with test_dispatch.dispatcher_process(
                    dsn, "http://127.0.0.1:1", port,
                    LEASE_MODE=mode, LEASE_TABLE="test", LEASE_AUTO_ACQUIRE="false",
                    LEASE_LIVENESS_SECONDS="2", LEASE_RENEW_SECONDS="1",
                    LEASE_TTL_SECONDS="2", LEASE_FENCE_SECONDS="1",
                    DYNAMODB_ENDPOINT="http://127.0.0.1:1", AWS_ACCESS_KEY_ID="test",
                    AWS_SECRET_ACCESS_KEY="test", AWS_DEFAULT_REGION="ap-northeast-2",
                ):
                    await wait_for_status(client, 200)
                    await asyncio.sleep(2.5)
                    assert (await client.get("/livez")).status_code == 200
            finally:
                await leader.release()

    asyncio.run(exercise())


def test_livez_limit_shorter_than_lease_ttl_is_rejected(dsn):
    async def exercise():
        async with test_dispatch.dispatcher_process(
            dsn, "http://127.0.0.1:1", test_dispatch.free_port(),
            LEASE_MODE="dynamodb", LEASE_TABLE="test", LEASE_AUTO_ACQUIRE="false",
            LEASE_LIVENESS_SECONDS="14", DYNAMODB_ENDPOINT="http://127.0.0.1:1",
            AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
            AWS_DEFAULT_REGION="ap-northeast-2",
        ) as process:
            async with asyncio.timeout(8):
                assert await process.wait() != 0

    asyncio.run(exercise())

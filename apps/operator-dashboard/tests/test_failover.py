"""Dashboard reads keep working when a standby is promoted (multi-host DSN)."""

import asyncio
import subprocess
import time
import uuid
from pathlib import Path

import httpx
from jammy_common.config import CommonConfig
from operator_dashboard.auth import BasicAuth
from operator_dashboard.main import Settings, create_app, open_pool

ROOT = Path(__file__).resolve().parents[3]


def docker(*args: str) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    assert result.returncode == 0, f"docker {' '.join(args)}: {result.stderr}"
    return result.stdout.strip()


def wait_postgres(container: str) -> None:
    deadline = time.monotonic() + 90
    while subprocess.run(
        ["docker", "exec", container, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
        capture_output=True, check=False,
    ).returncode != 0:
        assert time.monotonic() < deadline, docker("logs", container)
        time.sleep(0.25)


def published(container: str) -> str:
    return docker("port", container, "5432/tcp").splitlines()[0].strip()


def test_dashboard_reconnects_after_promotion(monkeypatch):
    name = f"dash-failover-{uuid.uuid4().hex[:8]}"
    primary, standby = f"{name}-a", f"{name}-b"
    docker("network", "create", name)
    try:
        docker("run", "-d", "--name", primary, "--network", name, "-p", "127.0.0.1::5432",
               "-e", "POSTGRES_PASSWORD=test", "postgres:17.12-trixie")
        wait_postgres(primary)
        for migration in sorted((ROOT / "contracts/db/migrations").glob("*.up.sql")):
            subprocess.run(
                ["docker", "exec", "-i", "-u", "postgres", primary,
                 "psql", "-q", "-v", "ON_ERROR_STOP=1", "-d", "postgres"],
                input=migration.read_text(), text=True, check=True, capture_output=True,
            )
        docker("exec", primary, "sh", "-c",
               'echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"')
        docker("exec", "-u", "postgres", primary, "psql", "-qAtc", "SELECT pg_reload_conf()")
        docker("run", "-d", "--name", standby, "--network", name, "-p", "127.0.0.1::5432",
               "--user", "postgres", "--entrypoint", "sh", "postgres:17.12-trixie", "-c",
               f'pg_basebackup -d "host={primary} user=postgres password=test" -D "$PGDATA" '
               '-R -X stream && chmod 700 "$PGDATA" && exec postgres')
        wait_postgres(standby)
        dsn = (f"postgresql://postgres:test@{published(primary)},{published(standby)}/postgres"
               "?target_session_attrs=read-write&connect_timeout=3")
        monkeypatch.setenv("SITE_ID", "test")
        monkeypatch.setenv("DATABASE_URL", dsn)

        async def exercise():
            pool = await open_pool(CommonConfig.from_env())
            try:
                settings = Settings(BasicAuth({"operator": b"pw"}), b"key", "http://upstream", 60, 120)
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=create_app(pool, settings, None)),
                    base_url="http://dashboard", auth=("operator", "pw"),
                ) as client:
                    before = await client.get("/api/overview")
                    assert before.status_code == 200, before.text
                    docker("exec", "-u", "postgres", standby, "psql", "-qAtc", "SELECT pg_promote()")
                    docker("stop", "-t", "1", primary)
                    after = await client.get("/api/overview")
                    assert after.status_code == 200, after.text
            finally:
                await pool.close()

        asyncio.run(exercise())
    finally:
        subprocess.run(["docker", "rm", "-f", primary, standby], capture_output=True, check=False)
        subprocess.run(["docker", "network", "rm", name], capture_output=True, check=False)

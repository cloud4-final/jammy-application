"""Serve the operator dashboard and its separate admin endpoints."""

import asyncio
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from jammy_common import db, lifecycle, logging, obs
from jammy_common.admin import AdminServer
from jammy_common.config import (
    CommonConfig,
    ConfigError,
    config_error_exit,
    env,
    env_duration,
    validate_database_url,
)
from jammy_common.http import HeaderTimeoutProtocol
from psycopg.conninfo import conninfo_to_dict
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from . import queries, submit
from .auth import CHALLENGE, BasicAuth

SERVICE = "operator-dashboard"
STATIC = Path(__file__).with_name("static")


def query_response(data) -> JSONResponse:
    if data is None:
        raise HTTPException(404, "Resource not found")
    return JSONResponse(jsonable_encoder(data, custom_encoder={
        Decimal: lambda value: format(value, ".3f"),
        datetime: lambda value: value.astimezone(UTC).isoformat().replace("+00:00", "Z"),
    }))


@dataclass(frozen=True)
class Settings:
    auth: BasicAuth
    secret: bytes = field(repr=False)
    instruction_api_url: str
    state_max_age: int
    grace_seconds: int

    @classmethod
    def from_env(cls) -> Settings:
        users = env("DASHBOARD_USERS_FILE", required=True)
        auth = BasicAuth.from_file(users)
        secret = env("DASHBOARD_HMAC_SECRET", required=True).encode()
        upstream = env("INSTRUCTION_API_URL", required=True)
        try:
            url = httpx.URL(upstream)
            if (url.scheme not in {"http", "https"} or not url.host or url.userinfo
                    or url.raw_path != b"/" or url.fragment):
                raise ValueError
        except (ValueError, httpx.InvalidURL):
            raise ConfigError("INSTRUCTION_API_URL must be an HTTP(S) origin") from None
        return cls(
            auth, secret, str(url).rstrip("/"),
            env_duration("ALLOCATION_STATE_MAX_AGE", "120s", units_hint="such as 120s"),
            env_duration("COMPLIANCE_GRACE_SECONDS", "120"),
        )


def create_app(
    pool: AsyncConnectionPool, settings: Settings, upstream: httpx.AsyncClient,
) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.mount("/static", StaticFiles(directory=STATIC), name="static")

    @app.middleware("http")
    async def authenticate(request: Request, call_next):
        if not settings.auth.accepts(request.headers.get("authorization", "")):
            response = JSONResponse(
                {"detail": "Valid Basic authentication is required"},
                status_code=401, headers={"WWW-Authenticate": CHALLENGE},
            )
        else:
            try:
                response = await call_next(request)
            except (psycopg.Error, PoolTimeout):
                response = JSONResponse({"detail": "Database unavailable"}, status_code=503)
        response.headers["Content-Security-Policy"] = "default-src 'self'; frame-ancestors 'none'"
        response.headers["X-Content-Type-Options"] = "nosniff"
        if request.url.path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.get("/")
    async def index():
        return FileResponse(STATIC / "index.html")

    @app.get("/api/overview")
    async def overview():
        return query_response(await queries.overview(pool, settings.state_max_age))

    @app.get("/api/instructions")
    async def instructions(limit: int = Query(50, ge=1, le=200)):
        return query_response(await queries.instructions(pool, limit))

    @app.post("/api/instructions")
    async def post_instruction(request: Request):
        return await submit.forward(request, upstream, settings.instruction_api_url, settings.secret)

    @app.get("/api/instructions/{id:path}")
    async def instruction(id: str):
        if "\0" in id:
            raise HTTPException(404, "Resource not found")
        return query_response(await queries.instruction_detail(pool, id))

    @app.get("/api/ranking")
    async def ranking():
        return query_response(await queries.ranking(pool, settings.state_max_age))

    @app.get("/api/anomalies")
    async def anomalies(minutes: int = Query(60, ge=1, le=1440)):
        return query_response(await queries.anomalies(pool, minutes))

    @app.get("/api/plants/{asset_id:path}")
    async def plant(asset_id: str, instruction_id: str | None = None):
        if "\0" in asset_id or (instruction_id is not None and "\0" in instruction_id):
            raise HTTPException(404, "Resource not found")
        return query_response(await queries.plant_detail(
            pool, asset_id, instruction_id,
            state_max_age=settings.state_max_age, grace_seconds=settings.grace_seconds,
        ))

    return app


class _PublicServer(uvicorn.Server):
    @contextmanager
    def capture_signals(self):
        # The common lifecycle handles process signals for both servers.
        yield


# libpq settings that make a vanished primary fail fast. They stay out of
# DATABASE_URL because the Go services send unknown URL keys to the server.
FAILOVER_KWARGS = {
    "keepalives": 1,
    "keepalives_idle": 5,
    "keepalives_interval": 5,
    "keepalives_count": 3,
    "tcp_user_timeout": 10000,
}


def connection_kwargs(conninfo: str) -> dict[str, object]:
    kwargs: dict[str, object] = {
        "options": "-c default_transaction_read_only=on", **FAILOVER_KWARGS,
    }
    params = conninfo_to_dict(conninfo)
    if "connect_timeout" not in params:
        kwargs["connect_timeout"] = 3
    if params.get("target_session_attrs") == "read-write":
        # The read-only session option never satisfies read-write; primary
        # selects the same server.
        kwargs["target_session_attrs"] = "primary"
    return kwargs


async def open_pool(cfg: CommonConfig) -> AsyncConnectionPool:
    minimum, maximum = db.worker_pool_limits(1, 0)
    conninfo = validate_database_url(env("DATABASE_URL", required=True))
    pool = AsyncConnectionPool(
        name=cfg.instance_id,
        conninfo=conninfo,
        kwargs=connection_kwargs(conninfo),
        min_size=minimum,
        max_size=maximum,
        open=False,
        check=AsyncConnectionPool.check_connection,
    )
    await pool.open(wait=False)
    return pool


async def serve(stop: asyncio.Event, cfg: CommonConfig, settings: Settings) -> None:
    logging.setup(SERVICE, cfg)
    obs.setup(SERVICE, cfg)
    pool = await open_pool(cfg)
    admin = AdminServer(cfg.admin_port, {"postgres": lambda: db.ping(pool)})
    try:
        async with httpx.AsyncClient(timeout=submit.TIMEOUT, trust_env=False) as upstream:
            public = _PublicServer(uvicorn.Config(
                create_app(pool, settings, upstream),
                host="0.0.0.0",
                port=cfg.http_port,
                workers=1,
                lifespan="off",
                http=HeaderTimeoutProtocol,
                log_config=None,
                access_log=False,
            ))
            await admin.start()
            async with asyncio.TaskGroup() as tasks:
                public_task = tasks.create_task(public.serve())
                stopping = tasks.create_task(stop.wait())
                await asyncio.wait({public_task, stopping}, return_when=asyncio.FIRST_COMPLETED)
                admin.set_draining()
                public.should_exit = True
                stopping.cancel()
    finally:
        await admin.close()
        await pool.close()


@config_error_exit
def main() -> None:
    cfg = CommonConfig.from_env()
    settings = Settings.from_env()
    lifecycle.run(lambda stop: serve(stop, cfg, settings), cfg)


if __name__ == "__main__":
    main()

import asyncio
import socket
from importlib.resources import files
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from jammy_common.config import CommonConfig, ConfigError
from operator_dashboard.auth import BasicAuth
from operator_dashboard.main import Settings, create_app, serve

AUTH = BasicAuth({"operator": b"password"})
SETTINGS = Settings(AUTH, b"signing-secret", "http://instruction-api", 120, 120)


@pytest.fixture
def client():
    app = create_app(None, SETTINGS, None)

    def get(path, auth=None):
        async def request():
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://dashboard", auth=auth,
            ) as client:
                return await client.get(path)

        return asyncio.run(request())

    return get


@pytest.mark.parametrize("missing", [
    "DASHBOARD_USERS_FILE", "DASHBOARD_HMAC_SECRET", "INSTRUCTION_API_URL",
])
def test_config_requires_dashboard_values(monkeypatch, tmp_path, missing):
    users = tmp_path / "users.json"
    users.write_text('{"operator":"password"}')
    for name, value in {
        "DASHBOARD_USERS_FILE": str(users),
        "DASHBOARD_HMAC_SECRET": "key",
        "INSTRUCTION_API_URL": "http://instruction-api:8080",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("DASHBOARD_HMAC_SECRET_FILE", raising=False)
    monkeypatch.delenv(missing)
    with pytest.raises(ConfigError, match=f"^{missing} is required$"):
        Settings.from_env()


def test_secret_file_takes_precedence(monkeypatch, tmp_path):
    users = tmp_path / "users.json"
    users.write_text('{"operator":"password"}')
    secret = tmp_path / "secret"
    secret.write_text("file-key\n")
    monkeypatch.setenv("DASHBOARD_USERS_FILE", str(users))
    monkeypatch.setenv("DASHBOARD_HMAC_SECRET", "env-key")
    monkeypatch.setenv("DASHBOARD_HMAC_SECRET_FILE", str(secret))
    monkeypatch.setenv("INSTRUCTION_API_URL", "http://instruction-api")
    monkeypatch.setenv("ALLOCATION_STATE_MAX_AGE", "45s")
    assert Settings.from_env().secret == b"file-key"
    assert Settings.from_env().state_max_age == 45


@pytest.mark.parametrize("path", ["/", "/static/app.js", "/api/overview"])
@pytest.mark.parametrize("auth", [None, ("unknown", "password"), ("operator", "wrong")])
def test_public_routes_require_valid_basic_auth(client, path, auth):
    response = client(path, auth)
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == 'Basic realm="jammy-dashboard"'
    if path.startswith("/api/"):
        assert response.headers["cache-control"] == "no-store"


def test_index_headers(client):
    response = client("/", ("operator", "password"))
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert response.headers["content-security-policy"] == "default-src 'self'; frame-ancestors 'none'"
    assert response.headers["x-content-type-options"] == "nosniff"


@pytest.mark.parametrize(("path", "content_type"), [
    ("app.js", "javascript"), ("app.css", "text/css"),
])
def test_static_is_packaged_and_self_contained(client, path, content_type):
    resource = files("operator_dashboard") / "static"
    assert (resource / "index.html").is_file()
    assert (resource / path).is_file()
    response = client(f"/static/{path}", ("operator", "password"))
    assert response.status_code == 200
    assert content_type in response.headers["content-type"]
    for forbidden in ("http://", "https://", "innerHTML"):
        assert forbidden not in response.text


def test_admin_endpoints_are_only_on_admin_server(monkeypatch):
    def port():
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return str(sock.getsockname()[1])

    monkeypatch.setenv("SITE_ID", "test")
    monkeypatch.setenv("HTTP_PORT", port())
    monkeypatch.setenv("ADMIN_PORT", port())
    cfg = CommonConfig.from_env()

    async def exercise():
        stop = asyncio.Event()
        pool = AsyncMock()
        with patch("operator_dashboard.main.open_pool", return_value=pool), patch(
            "operator_dashboard.main.db.ping", return_value=True,
        ):
            task = asyncio.create_task(serve(stop, cfg, SETTINGS))
            try:
                async with httpx.AsyncClient(trust_env=False) as http:
                    async with asyncio.timeout(5):
                        while True:
                            try:
                                await http.get(f"http://127.0.0.1:{cfg.http_port}/")
                                break
                            except httpx.ConnectError:
                                await asyncio.sleep(0.02)
                    for path in ("/livez", "/readyz", "/metrics"):
                        public = await http.get(f"http://127.0.0.1:{cfg.http_port}{path}",
                                                auth=("operator", "password"))
                        admin = await http.get(f"http://127.0.0.1:{cfg.admin_port}{path}")
                        assert public.status_code == 404
                        assert admin.status_code == 200
            finally:
                stop.set()
                await task

    asyncio.run(exercise())

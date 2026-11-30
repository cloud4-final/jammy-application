import asyncio
import json
import time
from pathlib import Path

import httpx
import pytest
from operator_dashboard.auth import BasicAuth
from operator_dashboard.main import Settings, create_app
from operator_dashboard.submit import sign

SECRET = b"dashboard-test-secret"
PATH = "/api/instructions"
HEADERS = {"Content-Type": "application/json; charset=utf-8", "Origin": "http://dashboard"}
BODY = (
    b'{ "instruction_id": "draft/one", "target_reduction_kw": "12.500",'
    b' "valid_from": "2026-11-30T04:00:00Z", "valid_until": "2026-11-30T04:10:00Z" }\n'
)
VECTORS = Path(__file__).resolve().parents[3] / "contracts/testdata/hmac_cases.json"


@pytest.mark.parametrize("vector", json.loads(VECTORS.read_text()))
def test_hmac_vectors(vector):
    assert sign(
        vector["secret"].encode(), vector["timestamp"], vector["method"], vector["path"],
        vector["body"].encode(),
    ) == vector["expected_signature"]


def post(handler, *, body=BODY, headers=HEADERS, auth=("operator", "pw")):
    async def exercise():
        settings = Settings(BasicAuth({"operator": b"pw"}), SECRET, "http://upstream", 120, 120)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as upstream:
            app = create_app(None, settings, upstream)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://dashboard", auth=auth,
            ) as client:
                return await client.post(PATH, content=body, headers=headers)

    return asyncio.run(exercise())


@pytest.mark.parametrize("status", [202, 200, 409, 422])
def test_signed_proxy_forwards_untouched_body_and_status(status, caplog):
    receipt = b'{ "status": "fixture", "instruction_id": "draft/one" }\n'

    def upstream(request):
        assert request.method == "POST"
        assert request.url.raw_path == b"/v1/instructions"
        assert request.headers["X-Jammy-Key-Id"] == "dashboard"
        timestamp = int(request.headers["X-Jammy-Timestamp"])
        assert abs(timestamp - int(time.time())) < 5
        assert request.content == BODY
        assert request.headers["X-Jammy-Signature"] == sign(
            SECRET, timestamp, "POST", "/v1/instructions", request.content,
        )
        assert "Authorization" not in request.headers
        return httpx.Response(status, content=receipt, headers={"X-Jammy-Internal": "private"})

    response = post(upstream)
    assert response.status_code == status
    assert response.content == receipt
    assert "x-jammy-internal" not in response.headers
    assert "access-control-allow-origin" not in response.headers
    assert response.headers["cache-control"] == "no-store"
    assert SECRET.decode() not in response.text + caplog.text


@pytest.mark.parametrize(("body", "headers", "auth", "status"), [
    (b"{}", HEADERS, ("operator", "pw"), 422),
    (BODY.replace(b"draft/one", b"bad\\u0000id"), HEADERS, ("operator", "pw"), 422),
    (BODY, HEADERS | {"Content-Type": "text/plain"}, ("operator", "pw"), 415),
    (BODY, HEADERS | {"Origin": "http://other"}, ("operator", "pw"), 403),
    (BODY, HEADERS | {"Origin": "null"}, ("operator", "pw"), 403),
    (BODY, HEADERS | {"Origin": "http://dashboard:444"}, ("operator", "pw"), 403),
    (BODY, {"Content-Type": "application/json"}, ("operator", "pw"), 403),
    (BODY, HEADERS, None, 401),
    (BODY + b" " * (65537 - len(BODY)), HEADERS, ("operator", "pw"), 413),
])
def test_invalid_requests_do_not_call_upstream(body, headers, auth, status):
    def unexpected(request):
        pytest.fail("Invalid request reached instruction-api")

    assert post(unexpected, body=body, headers=headers, auth=auth).status_code == status


def test_maximum_size_body_is_accepted():
    body = BODY + b" " * (65536 - len(BODY))

    def upstream(request):
        assert request.content == body
        return httpx.Response(202, json={"status": "accepted"})

    assert post(upstream, body=body).status_code == 202


@pytest.mark.parametrize("error", [httpx.ConnectError, httpx.ReadTimeout])
def test_upstream_failure_is_a_generic_problem(error, caplog):
    def upstream(request):
        raise error(SECRET.decode(), request=request)

    response = post(upstream)
    assert response.status_code == 502
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["status"] == 502
    assert SECRET.decode() not in response.text + caplog.text


def test_non_json_upstream_response_is_a_generic_problem():
    response = post(lambda request: httpx.Response(200, text="<html>unexpected</html>"))
    assert response.status_code == 502
    assert response.headers["content-type"] == "application/problem+json"

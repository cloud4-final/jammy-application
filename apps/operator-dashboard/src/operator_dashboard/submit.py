"""Validate browser requests and sign the original bytes for instruction-api."""

import asyncio
import hashlib
import hmac
import time
from urllib.parse import urlsplit

import httpx
from fastapi import Request
from fastapi.responses import JSONResponse, Response
from jammy_common.instructions import Instruction
from pydantic import ValidationError
from starlette.requests import ClientDisconnect

PATH = "/v1/instructions"
MAX_BODY = 64 * 1024
KEY_ID = "dashboard"
TIMEOUT = 5


def sign(secret: bytes, ts: int, method: str, path: str, body: bytes) -> str:
    digest = hashlib.sha256(body).hexdigest()
    return hmac.digest(secret, f"{ts}\n{method}\n{path}\n{digest}".encode(), "sha256").hex()


def problem(code: str, status: int, title: str) -> JSONResponse:
    return JSONResponse(
        {"type": f"https://jammy.dev/problems/{code}", "title": title, "status": status},
        status_code=status, media_type="application/problem+json",
    )


def same_origin(request: Request) -> bool:
    origins = request.headers.getlist("origin")
    hosts = request.headers.getlist("host")
    if len(origins) != 1 or len(hosts) != 1:
        return False
    try:
        origin = urlsplit(origins[0])
    except ValueError:
        return False
    return origin.scheme in {"http", "https"} and origin.netloc == hosts[0]


async def forward(request: Request, upstream: httpx.AsyncClient, url: str, secret: bytes) -> Response:
    media_type = request.headers.get("content-type", "").partition(";")[0].strip().lower()
    if media_type != "application/json":
        return problem("unsupported_media_type", 415, "Content-Type must be application/json")
    if not same_origin(request):
        return problem("invalid_origin", 403, "A matching Origin is required")

    body = bytearray()
    try:
        async for chunk in request.stream():
            if len(chunk) > MAX_BODY - len(body):
                return problem("payload_too_large", 413, "Payload exceeds 64 KiB")
            body.extend(chunk)
    except ClientDisconnect:
        return problem("bad_request", 400, "The request could not be processed")
    try:
        instruction = Instruction.model_validate_json(body)
    except ValidationError:
        return problem("invalid_body", 422, "The body does not match the instruction contract")
    if "\0" in instruction.instruction_id:
        return problem("invalid_body", 422, "The body does not match the instruction contract")

    data = bytes(body)
    timestamp = int(time.time())
    try:
        async with asyncio.timeout(TIMEOUT):
            response = await upstream.post(f"{url}{PATH}", content=data, headers={
                "Content-Type": "application/json",
                "X-Jammy-Key-Id": KEY_ID,
                "X-Jammy-Timestamp": str(timestamp),
                "X-Jammy-Signature": sign(secret, timestamp, "POST", PATH, data),
            }, follow_redirects=False)
        response.json()
    except (httpx.RequestError, TimeoutError, ValueError):
        return problem("upstream_unavailable", 502, "Instruction API unavailable")
    media_type = "application/problem+json" if response.status_code >= 400 else "application/json"
    return Response(response.content, status_code=response.status_code, media_type=media_type)

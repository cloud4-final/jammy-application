#!/usr/bin/env python3
"""Send signed instruction API probes and local SQS messages for the DR drill."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen


KEY_ID = "drill"
_stop_requested = False


def _signal_stop(_signum: int, _frame: Any) -> None:
    global _stop_requested
    _stop_requested = True


def _utc_string(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _body(instruction_id: str, now: datetime | None = None) -> bytes:
    current = now or datetime.now(timezone.utc)
    payload = {
        "instruction_id": instruction_id,
        "target_reduction_kw": "0.001",
        "valid_from": _utc_string(current - timedelta(seconds=1)),
        "valid_until": _utc_string(current + timedelta(seconds=600)),
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def _problem_type(content_type: str, data: bytes) -> str:
    if "application/problem+json" not in content_type.lower():
        return "-"
    try:
        value = json.loads(data)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return "-"
    problem = value.get("type") if isinstance(value, dict) else None
    return str(problem) if problem else "-"


def _signed_request(
    endpoint: str,
    method: str,
    path: str,
    body: bytes = b"",
    instruction_id: str | None = None,
    epoch: int | None = None,
) -> tuple[int, str]:
    secret = os.environ.get("DRILL_HMAC_SECRET")
    if not secret:
        raise ValueError("DRILL_HMAC_SECRET is required")
    timestamp = int(time.time())
    digest = hashlib.sha256(body).hexdigest()
    signing_input = f"{timestamp}\n{method}\n{path}\n{digest}".encode("utf-8")
    signature = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).hexdigest()
    headers = {
        "X-Jammy-Key-Id": KEY_ID,
        "X-Jammy-Timestamp": str(timestamp),
        "X-Jammy-Signature": signature,
        "Content-Type": "application/json",
    }
    if instruction_id is not None and method == "POST":
        headers["Idempotency-Key"] = instruction_id
    if epoch is not None:
        headers["X-Jammy-Lease-Epoch"] = str(epoch)

    request = Request(
        endpoint.rstrip("/") + path,
        data=body if method == "POST" else None,
        headers=headers,
        method=method,
    )
    try:
        with urlopen(request, timeout=2) as response:
            data = response.read()
            return response.status, _problem_type(response.headers.get("Content-Type", ""), data)
    except HTTPError as exc:
        data = exc.read()
        return exc.code, _problem_type(exc.headers.get("Content-Type", ""), data)
    except (TimeoutError, URLError, OSError):
        return 0, "-"


def _write_event(stream: Any, event: str, instruction_id: str, endpoint: str, status: int) -> None:
    stream.write(
        json.dumps(
            {
                "ev": event,
                "id": instruction_id,
                "t": time.time(),
                "endpoint": endpoint,
                "status": status,
            }
        )
        + "\n"
    )
    stream.flush()


def run_client(args: argparse.Namespace) -> int:
    endpoints = [endpoint.strip() for endpoint in args.endpoints.split(",") if endpoint.strip()]
    if not endpoints:
        raise ValueError("at least one API endpoint is required")
    if args.interval <= 0:
        raise ValueError("--interval must be positive")
    try:
        os.environ["DRILL_HMAC_SECRET"]
    except KeyError as exc:
        raise ValueError("DRILL_HMAC_SECRET is required") from exc

    signal.signal(signal.SIGTERM, _signal_stop)
    signal.signal(signal.SIGINT, _signal_stop)
    log_path = Path(args.log)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    sequence = 0
    next_generation = time.monotonic()
    with log_path.open("a", encoding="utf-8") as log:
        while not _stop_requested and not Path(args.stop_file).exists():
            sequence += 1
            instruction_id = f"drill-{args.run_id}-{sequence:05d}"
            body = _body(instruction_id)
            _write_event(log, "gen", instruction_id, "", 0)
            giveup_at = time.monotonic() + 120
            endpoint_index = 0
            acknowledged = False
            while time.monotonic() < giveup_at:
                endpoint = endpoints[endpoint_index % len(endpoints)]
                endpoint_index += 1
                status, _problem = _signed_request(
                    endpoint,
                    "POST",
                    "/v1/instructions",
                    body,
                    instruction_id=instruction_id,
                )
                _write_event(log, "attempt", instruction_id, endpoint, status)
                if status in (200, 202):
                    _write_event(log, "ack", instruction_id, endpoint, status)
                    acknowledged = True
                    break
                time.sleep(min(0.5, max(0.0, giveup_at - time.monotonic())))
            if not acknowledged:
                _write_event(log, "giveup", instruction_id, "", 0)

            next_generation += args.interval
            delay = next_generation - time.monotonic()
            if delay > 0 and not _stop_requested:
                time.sleep(delay)
            elif delay < -args.interval:
                next_generation = time.monotonic()
    return 0


def send_sqs(args: argparse.Namespace) -> int:
    if args.count < 0:
        raise ValueError("--count must not be negative")
    try:
        import boto3
    except ImportError as exc:
        raise ValueError("sqs-send requires boto3") from exc

    endpoint = args.endpoint.rstrip("/")
    parsed = urlsplit(endpoint)
    if not parsed.scheme or not parsed.netloc:
        raise ValueError("--endpoint must be an absolute URL")
    client = boto3.client(
        "sqs",
        endpoint_url=endpoint,
        region_name="ap-northeast-2",
        aws_access_key_id="jammy",
        aws_secret_access_key="jammy",
    )
    queue_url = f"{endpoint}/000000000000/jammy-instructions"
    output = Path(args.out)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("a", encoding="utf-8") as stream:
        for index in range(1, args.count + 1):
            instruction_id = f"{args.prefix}-{index}"
            response = client.send_message(
                QueueUrl=queue_url,
                MessageBody=_body(instruction_id).decode("utf-8"),
            )
            if not response.get("MessageId"):
                raise RuntimeError(f"SQS did not return a MessageId for {instruction_id}")
            stream.write(instruction_id + "\n")
            stream.flush()
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="send instructions until a stop file appears")
    run.add_argument("--endpoints", required=True)
    run.add_argument("--interval", type=float, default=3)
    run.add_argument("--log", required=True)
    run.add_argument("--stop-file", required=True)
    run.add_argument("--run-id", default=os.environ.get("RUN_ID", "drill"))
    run.set_defaults(func=run_client)

    sqs = commands.add_parser("sqs-send", help="enqueue a fixed batch of instructions")
    sqs.add_argument("--endpoint", required=True)
    sqs.add_argument("--count", type=int, required=True)
    sqs.add_argument("--prefix", required=True)
    sqs.add_argument("--out", required=True)
    sqs.set_defaults(func=send_sqs)

    post = commands.add_parser("post", help="POST one signed instruction")
    post.add_argument("--endpoint", required=True)
    post.add_argument("--id", required=True)
    post.add_argument("--epoch", type=int)
    post.set_defaults(func=post_once)

    get = commands.add_parser("get", help="GET one instruction")
    get.add_argument("--endpoint", required=True)
    get.add_argument("--id", required=True)
    get.set_defaults(func=get_once)
    return parser


def post_once(args: argparse.Namespace) -> int:
    body = _body(args.id)
    status, problem = _signed_request(
        args.endpoint,
        "POST",
        "/v1/instructions",
        body,
        instruction_id=args.id,
        epoch=args.epoch,
    )
    print(f"{status} {problem}")
    return 0


def get_once(args: argparse.Namespace) -> int:
    path = "/v1/instructions/" + quote(args.id, safe="")
    status, _problem = _signed_request(args.endpoint, "GET", path)
    print(status)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"client.py: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

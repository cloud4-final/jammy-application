"""Relay authenticated dashboard requests to the two approved schedulers."""

import argparse
from datetime import datetime
from hmac import compare_digest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
from pathlib import Path
import re
import shlex
import subprocess
from threading import BoundedSemaphore


MAX_REQUEST = 8192
MAX_RESPONSE = 65_536
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}")
TOKEN = re.compile(r"[0-9a-f]{64}")
HOSTS = {"ess": "jammy-load", "datacenter": "jammy-load", "d1": "jammy-d1"}
SCRIPTS = {
    "ess": "/home/daji/.local/share/jammy-virtual-ess/current/ess_scheduler.py",
    "datacenter": "/home/daji/.local/share/jammy-virtual-ess/current/ess_scheduler.py",
    "d1": "/home/daji/jammy/d1-catalog-audit/current/schedule.py",
}


def identifier(value):
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError("Invalid scheduling identifier")
    return value


def instant(value):
    if not isinstance(value, str) or len(value) > 35:
        raise ValueError("Invalid scheduling time")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None or parsed.microsecond:
        raise ValueError("The scheduled time needs a timezone and whole seconds")
    return parsed.isoformat()


def command_args(envelope):
    if not isinstance(envelope, dict) or set(envelope) != {"operator", "command"}:
        raise ValueError("Invalid operator request")
    operator = envelope["operator"]
    if not isinstance(operator, str) or not 1 <= len(operator) <= 96 or not operator.isprintable():
        raise ValueError("Invalid authenticated operator")
    command = envelope["command"]
    if not isinstance(command, dict):
        raise ValueError("Invalid scheduling request")
    target = command.get("target")
    if not isinstance(target, str) or target not in HOSTS:
        raise ValueError("Unknown scheduling target")
    operation = command.get("operation")
    job = identifier(command.get("id"))
    fields = {"operation", "target", "id"}
    if operation == "status" and set(command) == fields:
        args = {
            "d1": ["status", job],
            "ess": ["status", "--passive", "--id", job],
            "datacenter": ["status-datacenter", "--id", job],
        }[target]
        return operator, target, job, None, args
    if operation != "approve":
        raise ValueError("Unknown scheduling operation")
    fields |= {"approval_id", "start"}
    approval = identifier(command.get("approval_id"))
    start = instant(command.get("start"))
    if target == "d1" and set(command) == fields | {"previous"}:
        return operator, target, job, approval, ["defer", job, instant(command["previous"]), start, approval]
    if target == "datacenter" and set(command) == fields | {"power_kw", "duration_seconds"}:
        power, duration = command["power_kw"], command["duration_seconds"]
        if (job != approval or ":" in approval or type(power) not in (float, int)
                or not math.isfinite(power) or not 0 < power <= 60
                or type(duration) is not int or not 60 <= duration <= 600):
            raise ValueError("Invalid virtual datacenter limits or approval ID")
        args = ["schedule-datacenter", "--id", job, "--approval-id", approval,
                "--power-kw", str(power), "--start", start, "--duration-seconds", str(duration)]
        return operator, target, job, approval, args
    if target == "ess" and set(command) == fields | {"kind", "power_kw", "duration_seconds"}:
        kind, power, duration = command["kind"], command["power_kw"], command["duration_seconds"]
        if (job != approval or ":" in approval or kind not in ("ess_charge", "ess_discharge")
                or type(power) not in (float, int) or not 0 < power <= 60 or not math.isfinite(power)
                or type(duration) is not int or not 10 <= duration <= 3600):
            raise ValueError("Invalid ESS limits or approval ID")
        args = ["schedule", "--id", job, "--approval-id", approval, "--kind", kind,
                "--power-kw", str(power), "--start", start, "--duration-seconds", str(duration)]
        return operator, target, job, approval, args
    raise ValueError("Unexpected scheduling fields")


def run_scheduler(ssh, target, args):
    remote = shlex.join(["/usr/bin/python3", SCRIPTS[target], *args])
    result = subprocess.run(
        [ssh, "ssh", f"daji@{HOSTS[target]}", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", remote],
        stdin=subprocess.DEVNULL, capture_output=True, timeout=8, check=False,
    )
    if result.returncode == 1:
        return 422, {"error": "예약 조건을 충족하지 않았거나 지정한 회차가 없습니다."}
    if result.returncode or len(result.stdout) > MAX_RESPONSE:
        return 502, {"error": "대상 스케줄러에서 결과를 받지 못했습니다."}
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        return 502, {"error": "대상 스케줄러 응답의 형식이 잘못됐습니다."}
    value["virtual"] = target in {"ess", "datacenter"}
    if isinstance(value.get("result"), dict):
        value["result"].pop("detail", None)
    return 200, value


class Bridge(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, credential, ssh):
        self.credential = credential
        self.ssh = ssh
        self.slots = BoundedSemaphore(4)
        super().__init__(address, Handler)


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(4)
        super().setup()

    def log_message(self, fmt, *args):
        pass

    def reply(self, status, value):
        data = json.dumps(value, ensure_ascii=False, allow_nan=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/healthz":
            self.reply(200, {"status": "ok"})
        else:
            self.reply(404, {"error": "unknown_path"})

    def do_POST(self):
        if self.path != "/v1/schedules":
            return self.reply(404, {"error": "unknown_path"})
        tokens = self.headers.get_all("Authorization", [])
        if len(tokens) != 1 or not compare_digest(tokens[0].encode(), self.server.credential):
            return self.reply(401, {"error": "authentication_required"})
        lengths = self.headers.get_all("Content-Length", [])
        if (len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdecimal()
                or len(lengths[0]) > 5 or not 0 < int(lengths[0]) <= MAX_REQUEST
                or self.headers.get_content_type() != "application/json"):
            return self.reply(400, {"error": "invalid_request_body"})
        if not self.server.slots.acquire(blocking=False):
            return self.reply(503, {"error": "스케줄러 요청이 많습니다. 기존 승인 ID로 다시 확인하세요."})
        try:
            envelope = json.loads(self.rfile.read(int(lengths[0])))
            operator, target, job, approval, args = command_args(envelope)
            try:
                status, result = run_scheduler(self.server.ssh, target, args)
            except (OSError, subprocess.TimeoutExpired, ValueError):
                status, result = 502, {"error": "대상 스케줄러의 응답을 확인하지 못했습니다."}
            if approval:
                print(json.dumps({"operator": operator, "target": target, "job": job,
                                  "approval_id": approval, "status": status}, ensure_ascii=False), flush=True)
            return self.reply(status, result)
        except (ValueError, TimeoutError):
            return self.reply(422, {"error": "예약 요청의 값이나 형식이 잘못됐습니다."})
        finally:
            self.server.slots.release()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--tailscale", type=Path, required=True)
    args = parser.parse_args()
    token = args.token_file.read_text().strip()
    if not TOKEN.fullmatch(token) or args.token_file.stat().st_mode & 0o077:
        parser.error("Supply the private scheduling bridge token file")
    if not args.tailscale.is_absolute():
        parser.error("Supply the absolute Tailscale client path")
    with Bridge(("127.0.0.1", args.port), f"Bearer {token}".encode(), str(args.tailscale)) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()

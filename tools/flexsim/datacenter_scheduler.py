"""Schedule the allowlisted demo data-processing workload on jammy-load."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


TENANT = "tenant-demo"
ASSET = "dc-demo-01"
JOB = "compute-demo"
STATE = Path.home() / ".local/state/jammy-datacenter-demo"
FIXTURE = Path(__file__).resolve().parent / "testdata/operating-day.json"
REHEARSAL = "http://127.0.0.1:18317/v1/rehearsals"
MIN_LEAD_SECONDS = 10


def time_value(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None or parsed.microsecond:
        raise ValueError("Use a timezone-qualified timestamp with whole seconds")
    return int(parsed.timestamp())


def utc(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec="seconds")


def now():
    return int(datetime.now(timezone.utc).timestamp())


@contextmanager
def transaction():
    STATE.mkdir(parents=True, exist_ok=True, mode=0o700)
    if STATE.is_symlink() or STATE.stat().st_mode & 0o077:
        raise ValueError("The scheduler state directory must be private")
    connection = sqlite3.connect(STATE / "jobs.sqlite3", timeout=4)
    connection.row_factory = sqlite3.Row
    try:
        with connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("""CREATE TABLE IF NOT EXISTS jobs (
                run_id TEXT PRIMARY KEY, original_start INTEGER NOT NULL,
                scheduled_at INTEGER NOT NULL, deadline INTEGER NOT NULL,
                state TEXT NOT NULL DEFAULT 'queued', instruction_id TEXT UNIQUE,
                instruction_sha256 TEXT, valid_until INTEGER,
                started_at INTEGER, finished_at INTEGER, result TEXT
            )""")
            yield connection
    finally:
        connection.close()


def queue(run_id, start, deadline):
    current = now()
    if not current + MIN_LEAD_SECONDS <= start < deadline <= current + 3600 or start % 60:
        raise ValueError("Require a whole-minute start and a future deadline within one hour")
    with transaction() as db:
        if db.execute("SELECT 1 FROM jobs WHERE state='queued'").fetchone():
            raise ValueError("A demo workload is already queued")
        db.execute("INSERT INTO jobs (run_id, original_start, scheduled_at, deadline) VALUES (?, ?, ?, ?)",
                   (run_id, start, start, deadline))
    return status(run_id)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def qualify(scenario_path):
    with scenario_path.open("rb") as source:
        body = source.read((1 << 20) + 1)
    if len(body) > 1 << 20:
        raise ValueError("The scenario exceeds the rehearsal limit")
    scenario = json.loads(body)
    if scenario["tenant_id"] != TENANT or len(scenario["jobs"]) != 1 or len(scenario["deliveries"]) != 1:
        raise ValueError("Submit one job and one approved demo delivery")
    job, delivery = scenario["jobs"][0], scenario["deliveries"][0]
    instruction = delivery["instruction"]
    identifier = instruction["instruction_id"]
    if (job["id"], job["asset_id"], instruction["job_id"], instruction["asset_id"], instruction["kind"]) != (
        JOB, ASSET, JOB, ASSET, "datacenter_load_shift"
    ) or delivery["approved"] is not True:
        raise ValueError("Only the approved demo workload can be moved")
    request = Request(REHEARSAL, data=body, headers={"Content-Type": "application/json"})
    with build_opener(ProxyHandler({}), NoRedirect()).open(request, timeout=4) as response:
        answer = json.load(response)
    report = answer["report"]
    if answer["tenant_id"] != TENANT or report["sample_only"] is not True:
        raise ValueError("Expected a demo response from the virtual equipment")
    acknowledgments, results = report["delivery_evidence"], report["operating_results"]
    target = time_value(instruction["run_at"])
    if (len(acknowledgments) != 1 or acknowledgments[0]["instruction_id"] != identifier or
        acknowledgments[0]["ack"] != "acked" or len(results) != 1 or results[0]["instruction_id"] != identifier or
        results[0]["decision"] != "compliant" or results[0]["deadline_met"] is not True or
        time_value(results[0]["effective_start"]) != target):
        raise ValueError("The virtual equipment did not accept the move and its deadline")
    return (identifier, sha256(body).hexdigest(), target, time_value(job["original_start"]),
            time_value(job["deadline"]), time_value(instruction["valid_from"]), time_value(instruction["valid_until"]))


def move(run_id, scenario):
    identifier, digest, target, original, deadline, valid_from, valid_until = qualify(scenario)
    with transaction() as db:
        previous = db.execute("SELECT run_id, instruction_sha256 FROM jobs WHERE instruction_id=?", (identifier,)).fetchone()
        if previous:
            if tuple(previous) != (run_id, digest):
                raise ValueError("Instruction ID already used with different input")
            ack = "duplicate"
        else:
            current = now()
            if (current < valid_from or current + MIN_LEAD_SECONDS > min(original, target)
                or target % 60 or target >= min(deadline, valid_until)):
                raise ValueError("The requested move falls outside the runnable window")
            changed = db.execute("""UPDATE jobs SET scheduled_at=?, instruction_id=?, instruction_sha256=?, valid_until=?
                WHERE run_id=? AND original_start=? AND deadline=? AND state='queued' AND instruction_id IS NULL""",
                (target, identifier, digest, valid_until, run_id, original, deadline))
            if changed.rowcount != 1:
                raise ValueError("The original queued job does not match the approved move")
            ack = "queued"
    return {"scheduler_ack": ack, **status(run_id)}


def process_sample():
    source = FIXTURE.read_bytes()
    rows = json.loads(source)["slots"]
    return {"input_sha256": sha256(source).hexdigest(), "processed_slots": len(rows),
            "mean_fixture_load_kw": sum(row["load_kw"] for row in rows) / len(rows)}


def tick():
    with transaction() as db:
        job = db.execute("SELECT * FROM jobs WHERE state='queued' AND scheduled_at<=?", (now(),)).fetchone()
        if not job:
            return None
        start = now()
        limit = min(job["deadline"], job["valid_until"] or job["deadline"])
        if start >= limit:
            db.execute("UPDATE jobs SET state='expired' WHERE run_id=?", (job["run_id"],))
        else:
            result = process_sample()
            finish = now()
            db.execute("UPDATE jobs SET state=?, started_at=?, finished_at=?, result=? WHERE run_id=?",
                       ("completed" if finish < limit else "late", start, finish, json.dumps(result), job["run_id"]))
    return status(job["run_id"])


def status(run_id):
    with transaction() as db:
        row = db.execute("SELECT * FROM jobs WHERE run_id=?", (run_id,)).fetchone()
    if not row:
        raise ValueError("Unknown workload run")
    evidence = {field: utc(row[field]) for field in ("original_start", "scheduled_at", "deadline", "started_at", "finished_at")
                if row[field] is not None}
    return {"tenant_id": TENANT, "asset_id": ASSET, "job_id": JOB, "run_id": run_id, "state": row["state"],
            "instruction_id": row["instruction_id"], "result": json.loads(row["result"] or "null"), **evidence}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("queue")
    create.add_argument("run_id")
    create.add_argument("start", type=time_value)
    create.add_argument("deadline", type=time_value)
    shift = commands.add_parser("move")
    shift.add_argument("run_id")
    shift.add_argument("scenario", type=Path)
    commands.add_parser("status").add_argument("run_id")
    commands.add_parser("tick")
    args = parser.parse_args()
    try:
        if args.command == "queue":
            result = queue(args.run_id, args.start, args.deadline)
        elif args.command == "move":
            result = move(args.run_id, args.scenario)
        elif args.command == "status":
            result = status(args.run_id)
        else:
            result = tick()
    except (OSError, ValueError, sqlite3.Error, KeyError, TypeError) as error:
        parser.exit(1, f"{error}\n")
    if result is not None:
        print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()

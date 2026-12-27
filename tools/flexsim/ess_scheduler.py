"""Persist and execute approved schedules for the virtual ESS on jammy-load."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path
import re
import sqlite3
from tempfile import NamedTemporaryFile
import time


TENANT = "tenant-demo"
ASSET = "ess-test-01"
PROFILE_ASSET = "ess-demo-01"
DC_ASSET = "dc-test-01"
PROFILE = Path(__file__).resolve().parent / "testdata/operating-day.json"
STATE = Path.home() / ".local/state/jammy-virtual-ess"
TICK_GRACE = 20
MIN_LEAD = 10
EPSILON = 1e-9
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}")


class ScheduleError(ValueError):
    pass


def write_json(path, value):
    with NamedTemporaryFile(dir=path.parent, delete=False, mode="w", encoding="utf-8") as staged:
        json.dump(value, staged, allow_nan=False, sort_keys=True)
        name = staged.name
    os.replace(name, path)


def timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None or parsed.microsecond:
        raise ValueError("Use a timezone-qualified timestamp with whole seconds")
    return int(parsed.timestamp())


def as_utc(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat() if value is not None else None


class Scheduler:
    def __init__(self, state_dir=STATE, profile=PROFILE):
        self.state_dir = state_dir
        scenario = json.loads(profile.read_text())
        storage = scenario["storage"]
        if (scenario["tenant_id"], storage["asset_id"]) != (TENANT, PROFILE_ASSET):
            raise ScheduleError("The scheduler accepts only the virtual ESS profile")
        self.capacity = storage["capacity_kwh"]
        self.max_power = storage["max_power_kw"]
        self.initial = storage["initial_soc_pct"]
        self.minimum = storage["min_soc_pct"]
        self.maximum = storage["max_soc_pct"]
        values = (self.capacity, self.max_power, self.initial, self.minimum, self.maximum)
        if (
            not all(math.isfinite(value) for value in values)
            or min(self.capacity, self.max_power) <= 0
            or not 0 <= self.minimum <= self.initial <= self.maximum <= 100
        ):
            raise ScheduleError("Invalid virtual ESS operating limits")
        self.profile_key = json.dumps(storage, sort_keys=True, separators=(",", ":"))

    @contextmanager
    def transaction(self):
        self.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        info = self.state_dir.stat()
        if self.state_dir.is_symlink() or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ScheduleError("The scheduler state directory must be private and owner-controlled")
        path = self.state_dir / "ess.sqlite3"
        if path.is_symlink():
            raise ScheduleError("The scheduler database must be a local file")
        connection = sqlite3.connect(path, timeout=5)
        connection.row_factory = sqlite3.Row
        try:
            with connection:
                connection.execute("BEGIN IMMEDIATE")
                connection.execute("""CREATE TABLE IF NOT EXISTS storage (
                    unit INTEGER PRIMARY KEY CHECK (unit=1), profile TEXT NOT NULL,
                    soc REAL NOT NULL, observed_at INTEGER NOT NULL
                )""")
                connection.execute("""CREATE TABLE IF NOT EXISTS schedules (
                    instruction_id TEXT PRIMARY KEY, approval_id TEXT UNIQUE NOT NULL,
                    power_kw REAL NOT NULL, start INTEGER NOT NULL, end INTEGER NOT NULL,
                    status TEXT NOT NULL, started_at INTEGER, finished_at INTEGER,
                    energy_kwh REAL NOT NULL DEFAULT 0, final_soc REAL
                )""")
                connection.execute("INSERT OR IGNORE INTO storage VALUES (1, ?, ?, 0)",
                                   (self.profile_key, self.initial))
                profile = connection.execute("SELECT profile FROM storage WHERE unit=1").fetchone()[0]
                if profile != self.profile_key:
                    raise ScheduleError("The virtual ESS profile differs from the stored profile")
                yield connection
        finally:
            connection.close()

    @staticmethod
    def finish(db, identifier, status, ended, soc):
        db.execute("""UPDATE schedules SET status=?, finished_at=?, final_soc=?
                   WHERE instruction_id=?""", (status, ended, soc, identifier))

    def advance(self, db, now):
        soc, observed = db.execute("SELECT soc, observed_at FROM storage WHERE unit=1").fetchone()
        if now < observed:
            raise ScheduleError("Clock moved backwards; wait for the last observed timestamp")
        active = db.execute("SELECT * FROM schedules WHERE status='running'").fetchone()
        if active:
            elapsed = min(now, active["end"]) - observed
            if now - observed > TICK_GRACE:
                self.finish(db, active["instruction_id"], "interrupted", observed, soc)
            else:
                energy = active["power_kw"] * elapsed / 3600
                soc -= energy / self.capacity * 100
                db.execute("UPDATE schedules SET energy_kwh=energy_kwh+? WHERE instruction_id=?",
                           (energy, active["instruction_id"]))
                if now >= active["end"]:
                    self.finish(db, active["instruction_id"], "completed", active["end"], soc)
        db.execute("""UPDATE schedules SET status='expired', finished_at=?, final_soc=?
                   WHERE status='queued' AND (start<? OR end<=?)""",
                   (now, soc, now - TICK_GRACE, now))
        pending = db.execute("""SELECT * FROM schedules WHERE status='queued' AND start<=?
                             ORDER BY start""", (now,)).fetchone()
        if pending and not db.execute("SELECT 1 FROM schedules WHERE status='running'").fetchone():
            if not self.in_bounds(soc, pending["power_kw"], pending["end"] - now):
                self.finish(db, pending["instruction_id"], "soc_limit", now, soc)
            else:
                db.execute("""UPDATE schedules SET status='running', started_at=?
                           WHERE instruction_id=?""", (now, pending["instruction_id"]))
        if active or pending:
            db.execute("UPDATE storage SET soc=?, observed_at=? WHERE unit=1", (soc, now))
        return soc

    def in_bounds(self, soc, power, duration):
        target = soc - power * duration / 3600 / self.capacity * 100
        return self.minimum - EPSILON <= target <= self.maximum + EPSILON

    def queue(self, identifier, approval, kind, power, start, duration, now):
        if not IDENTIFIER.fullmatch(identifier) or not IDENTIFIER.fullmatch(approval):
            raise ScheduleError("Invalid instruction or approval ID")
        if kind not in {"ess_charge", "ess_discharge"} or not math.isfinite(power) or not 0 < power <= self.max_power:
            raise ScheduleError("Specify a valid ESS mode and power within the configured limit")
        if not 10 <= duration <= 3600:
            raise ScheduleError("Duration must be between 10 and 3600 seconds")
        power = -power if kind == "ess_charge" else power
        end = start + duration
        with self.transaction() as db:
            soc = self.advance(db, now)
            previous = db.execute("""SELECT * FROM schedules
                                  WHERE instruction_id=? OR approval_id=?""",
                                  (identifier, approval)).fetchall()
            if previous:
                same = (identifier, approval, power, start, end)
                fields = ("instruction_id", "approval_id", "power_kw", "start", "end")
                if len(previous) != 1 or tuple(previous[0][field] for field in fields) != same:
                    raise ScheduleError("Instruction or approval ID is already bound to different values")
                return {"ack": "duplicate", **self.job(previous[0])}
            if not now + MIN_LEAD <= start < end <= now + 86400:
                raise ScheduleError("Specify a future slot starting at least 10 seconds ahead and ending within 24 hours")
            booked = db.execute("""SELECT start, end, power_kw FROM schedules
                                WHERE status IN ('queued', 'running') ORDER BY start""").fetchall()
            if any(row["start"] < end and row["end"] > start for row in booked):
                raise ScheduleError("The virtual ESS already has a command in that time window")
            plan = sorted([tuple(row) for row in booked] + [(start, end, power)])
            for begins, ends, planned_power in plan:
                seconds = ends - max(begins, now)
                if not self.in_bounds(soc, planned_power, seconds):
                    raise ScheduleError("The combined schedule exceeds the virtual ESS charge limits")
                soc -= planned_power * seconds / 3600 / self.capacity * 100
            db.execute("""INSERT INTO schedules(instruction_id, approval_id, power_kw, start, end, status)
                       VALUES (?, ?, ?, ?, ?, 'queued')""", (identifier, approval, power, start, end))
            row = db.execute("SELECT * FROM schedules WHERE instruction_id=?", (identifier,)).fetchone()
            return {"ack": "queued", **self.job(row)}

    @staticmethod
    def job(row):
        result = dict(row)
        for field in ("start", "end", "started_at", "finished_at"):
            result[field] = as_utc(result[field])
        return result

    def status(self, now, identifier=None):
        with self.transaction() as db:
            soc = self.advance(db, now)
            active = db.execute("SELECT instruction_id, power_kw, end FROM schedules WHERE status='running'").fetchone()
            result = {"asset_id": ASSET, "tenant_id": TENANT, "virtual": True,
                      "observed_at": as_utc(now), "soc_pct": soc,
                      "power_kw": active["power_kw"] if active else 0.0,
                      "active": dict(active) if active else None}
            if identifier is not None:
                row = db.execute("SELECT * FROM schedules WHERE instruction_id=?", (identifier,)).fetchone()
                if row is None:
                    raise ScheduleError("Unknown instruction ID")
                result["schedule"] = self.job(row)
            return result

    def receipt(self, identifier):
        path = self.state_dir / "ess.sqlite3"
        connection = sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=4)
        connection.row_factory = sqlite3.Row
        try:
            row = connection.execute("SELECT * FROM schedules WHERE instruction_id=?", (identifier,)).fetchone()
            if row is None:
                raise ScheduleError("Unknown instruction ID")
            return {"asset_id": ASSET, "tenant_id": TENANT, "virtual": True, "schedule": self.job(row)}
        finally:
            connection.close()


    def ack(self, result, now):
        path = self.state_dir / f"ack-{result['instruction_id']}.json"
        with NamedTemporaryFile(dir=self.state_dir, mode="w", encoding="utf-8") as staged:
            json.dump({"ack_at": as_utc(now)}, staged)
            staged.flush()
            try:
                os.link(staged.name, path)
            except FileExistsError:
                pass
        return {**result, **json.loads(path.read_text())}

    @contextmanager
    def datacenter(self):
        path = self.state_dir / "virtual-datacenter.json"
        with (self.state_dir / "virtual-datacenter.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            data = json.loads(path.read_text()) if path.exists() else {}
            yield data, path

    def queue_datacenter(self, identifier, approval, power, start, duration, now):
        if not IDENTIFIER.fullmatch(identifier) or not IDENTIFIER.fullmatch(approval):
            raise ScheduleError("Invalid instruction or approval ID")
        if not math.isfinite(power) or not 0 < power <= 60 or not 60 <= duration <= 600:
            raise ScheduleError("Virtual datacenter requires 0–60 kW and a 60–600 second window")
        end = start + duration
        request = {"instruction_id": identifier, "approval_id": approval,
                   "power_kw": power, "start": start, "end": end}
        with self.datacenter() as (jobs, path):
            prior = [job for job in jobs.values() if
                     job["instruction_id"] == identifier or job["approval_id"] == approval]
            if prior:
                if len(prior) != 1 or any(prior[0].get(key) != value for key, value in request.items()):
                    raise ScheduleError("Instruction or approval ID is already bound to different values")
                return {"ack": "duplicate", **self.datacenter_view(prior[0], now)}
            if not now + MIN_LEAD <= start < end <= now + 86400:
                raise ScheduleError("Specify a future slot starting at least 10 seconds ahead and ending within 24 hours")
            if any(job["start"] < end and job["end"] > start for job in jobs.values()):
                raise ScheduleError("The virtual datacenter already has a job in that time window")
            entry = {**request, "ack_at": as_utc(now)}
            jobs[identifier] = entry
            write_json(path, jobs)
            return {"ack": "queued", **self.datacenter_view(entry, now)}

    @staticmethod
    def datacenter_view(job, now):
        if now < job["start"]:
            phase = "queued"
        elif now >= job["end"]:
            phase = "completed" if job.get("started_at") else "expired"
        else:
            phase = "running" if job.get("started_at") else "queued"
        return {**job, "asset_id": DC_ASSET, "tenant_id": TENANT, "virtual": True, "status": phase,
                "start": as_utc(job["start"]), "end": as_utc(job["end"])}

    def datacenter_receipt(self, identifier, now):
        with self.datacenter() as (jobs, _):
            if identifier not in jobs:
                raise ScheduleError("Unknown virtual datacenter instruction")
            return self.datacenter_view(jobs[identifier], now)

    def publish_meter_state(self, now):
        ess = self.status(now)
        active = None
        try:
            with self.datacenter() as (jobs, path):
                changed = False
                for job in jobs.values():
                    if job["start"] <= now < job["end"]:
                        active = job
                        if not job.get("started_at"):
                            job["started_at"] = as_utc(now)
                            changed = True
                    elif job.get("started_at") and not job.get("finished_at") and job["end"] <= now:
                        job["finished_at"] = as_utc(now)
                        changed = True
                if changed:
                    write_json(path, jobs)
        except (OSError, ValueError, TypeError, KeyError):
            active = None
            print("virtual datacenter schedule unavailable; no job applied", flush=True)
        write_json(self.state_dir / "meter-state.json", {
            "version": 1, "observed_at": now, ASSET: {
                "soc_pct": ess["soc_pct"], "capacity_kwh": self.capacity, "min_soc_pct": self.minimum,
                "max_soc_pct": self.maximum, "max_power_kw": self.max_power, "active": ess["active"],
            }, DC_ASSET: active,
        })


def run(controller):
    previous = None
    while True:
        now = int(time.time())
        if now != previous:
            controller.publish_meter_state(now)
            previous = now
        time.sleep(max(0.001, now + 1 - time.time()))


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=STATE)
    commands = parser.add_subparsers(dest="command", required=True)
    schedule = commands.add_parser("schedule")
    schedule.add_argument("--id", required=True)
    schedule.add_argument("--approval-id", required=True)
    schedule.add_argument("--kind", choices=("ess_charge", "ess_discharge"), required=True)
    schedule.add_argument("--power-kw", type=float, required=True)
    schedule.add_argument("--start", type=timestamp, required=True)
    schedule.add_argument("--duration-seconds", type=int, required=True)
    dc_schedule = commands.add_parser("schedule-datacenter")
    dc_schedule.add_argument("--id", required=True)
    dc_schedule.add_argument("--approval-id", required=True)
    dc_schedule.add_argument("--power-kw", type=float, required=True)
    dc_schedule.add_argument("--start", type=timestamp, required=True)
    dc_schedule.add_argument("--duration-seconds", type=int, required=True)
    dc_status = commands.add_parser("status-datacenter")
    dc_status.add_argument("--id", required=True)
    status = commands.add_parser("status")
    status.add_argument("--id")
    status.add_argument("--passive", action="store_true")
    commands.add_parser("tick")
    commands.add_parser("run")
    args = parser.parse_args()
    try:
        controller = Scheduler(args.state_dir)
        now = int(time.time())
        if args.command == "run":
            run(controller)
            return
        if args.command == "schedule":
            result = controller.queue(args.id, args.approval_id, args.kind, args.power_kw,
                                      args.start, args.duration_seconds, now)
            result = controller.ack(result, now)
        elif args.command == "schedule-datacenter":
            controller.status(now)
            result = controller.queue_datacenter(args.id, args.approval_id, args.power_kw, args.start,
                                                 args.duration_seconds, now)
        elif args.command == "status-datacenter":
            result = controller.datacenter_receipt(args.id, now)
        elif args.command == "status" and args.passive:
            if not args.id:
                raise ScheduleError("An instruction ID is required for a passive receipt")
            result = controller.receipt(args.id)
            receipt_path = controller.state_dir / f"ack-{result['schedule']['instruction_id']}.json"
            if receipt_path.exists():
                result["schedule"].update(json.loads(receipt_path.read_text()))
        else:
            result = controller.status(now, getattr(args, "id", None))
    except (OSError, ValueError, sqlite3.Error, KeyError, TypeError) as error:
        parser.exit(1, f"{error}\n")
    if args.command != "tick":
        print(json.dumps(result, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()

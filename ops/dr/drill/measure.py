#!/usr/bin/env python3
"""Summarize the instruction delivery and split-brain measurements."""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import Any, Sequence


def switch_seconds(events: Sequence[dict[str, Any]], t_fail: float, new_endpoint: str) -> float:
    """Return the first post-failure acknowledgement from the new endpoint."""
    for event in events:
        if (
            event.get("ev") == "ack"
            and event.get("endpoint") == new_endpoint
            and event.get("t", -math.inf) >= t_fail
        ):
            return float(event["t"]) - t_fail
    return math.inf


def lost_instructions(
    events: Sequence[dict[str, Any]], sqs_ids: Sequence[str], db_ids: Sequence[str]
) -> list[str]:
    """Return generated and queued instruction IDs absent from the active DB."""
    generated = {str(event["id"]) for event in events if event.get("ev") == "gen"}
    stored = set(db_ids)
    return sorted((generated | set(sqs_ids)) - stored)


def split_brain_writes(
    events: Sequence[dict[str, Any]],
    old_endpoint: str,
    t_takeover: float,
    old_db_rows: int,
) -> int:
    """Count old-site acknowledgements and rows created after takeover."""
    old_acks = sum(
        1
        for event in events
        if event.get("ev") == "ack"
        and event.get("endpoint") == old_endpoint
        and event.get("t", -math.inf) >= t_takeover
    )
    return old_acks + old_db_rows


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    with path.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, start=1):
            if not line.strip():
                continue
            value = json.loads(line)
            if not isinstance(value, dict):
                raise ValueError(f"{path}:{line_number}: expected a JSON object")
            events.append(value)
    return events


def _read_ids(path: Path) -> list[str]:
    with path.open(encoding="utf-8") as stream:
        return [line.strip() for line in stream if line.strip()]


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    report = subparsers.add_parser("report", help="report a site switch measurement")
    report.add_argument("--log", required=True, type=Path)
    report.add_argument("--sqs-ids", required=True, type=Path)
    report.add_argument("--db-ids", required=True, type=Path)
    report.add_argument("--t-fail", required=True, type=float)
    report.add_argument("--t-takeover", required=True, type=float)
    report.add_argument("--old", required=True)
    report.add_argument("--new", required=True)
    report.add_argument("--old-db-rows", required=True, type=int)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        events = _read_jsonl(args.log)
        sqs_ids = _read_ids(args.sqs_ids)
        db_ids = _read_ids(args.db_ids)
    except (OSError, UnicodeError, json.JSONDecodeError, ValueError) as exc:
        print(f"measure.py: {exc}", file=sys.stderr)
        return 2

    seconds = switch_seconds(events, args.t_fail, args.new)
    lost = lost_instructions(events, sqs_ids, db_ids)
    split = split_brain_writes(events, args.old, args.t_takeover, args.old_db_rows)
    report = {
        "switch_seconds": None if math.isinf(seconds) else round(seconds, 3),
        "lost_instructions": lost,
        "split_brain_writes": split,
        "sqs_rows": len(set(sqs_ids) & set(db_ids)),
    }
    print(json.dumps(report))

    if seconds >= 60 or math.isinf(seconds) or lost or split:
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

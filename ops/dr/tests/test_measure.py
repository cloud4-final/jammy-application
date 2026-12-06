import json
import math
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "ops" / "dr" / "drill"))

from measure import lost_instructions, main, split_brain_writes, switch_seconds


OLD = "http://127.0.0.1:18080"
NEW = "http://127.0.0.1:28080"


def ev(kind, t, endpoint="", id="x"):
    return {"ev": kind, "id": id, "t": t, "endpoint": endpoint, "status": 202}


def write(tmp_path, events, sqs_ids=(), db_ids=()):
    tmp_path.mkdir(parents=True, exist_ok=True)
    log = tmp_path / "c.jsonl"
    sqs = tmp_path / "s.txt"
    db = tmp_path / "d.txt"
    log.write_text("".join(json.dumps(item) + "\n" for item in events))
    sqs.write_text("".join(item + "\n" for item in sqs_ids))
    db.write_text("".join(item + "\n" for item in db_ids))
    return [
        "report",
        "--log",
        str(log),
        "--sqs-ids",
        str(sqs),
        "--db-ids",
        str(db),
        "--t-fail",
        "100",
        "--t-takeover",
        "110",
        "--old",
        OLD,
        "--new",
        NEW,
        "--old-db-rows",
        "0",
    ]


def test_switch_seconds_uses_first_ack_on_new_endpoint():
    events = [
        ev("ack", 101, OLD),
        ev("ack", 99, NEW),
        ev("ack", 130, NEW),
        ev("ack", 131, NEW),
    ]

    assert switch_seconds(events, 100, NEW) == 30.0


def test_switch_seconds_inf_without_new_ack():
    assert switch_seconds([ev("ack", 101, OLD)], 100, NEW) == math.inf


def test_lost_counts_unstored_generated_and_sqs():
    events = [ev("gen", 100, id=id) for id in ("a", "b", "c")]

    assert lost_instructions(events, ["s1"], ["a", "c"]) == ["b", "s1"]


def test_split_brain_adds_old_acks_and_rows():
    events = [
        ev("ack", 111, OLD),
        ev("ack", 109, OLD),
        ev("ack", 120, NEW),
    ]

    assert split_brain_writes(events, OLD, 110, 2) == 3


def test_report_ok_prints_json_and_exits_0(tmp_path, capsys):
    argv = write(
        tmp_path,
        [ev("gen", 100, id="a"), ev("ack", 112, NEW, id="a")],
        ["s1"],
        ["a", "s1"],
    )

    assert main(argv) == 0
    assert json.loads(capsys.readouterr().out) == {
        "switch_seconds": 12.0,
        "lost_instructions": [],
        "split_brain_writes": 0,
        "sqs_rows": 1,
    }


def test_report_exits_4_on_slow_switch_lost_or_split_brain(tmp_path):
    slow_switch = write(tmp_path / "slow", [ev("ack", 160, NEW)])
    lost = write(tmp_path / "lost", [ev("gen", 100, id="a")])
    split = write(
        tmp_path / "split",
        [ev("gen", 100, id="a"), ev("ack", 112, NEW, id="a"), ev("ack", 111, OLD)],
        db_ids=["a"],
    )

    assert main(slow_switch) == 4
    assert main(lost) == 4
    assert main(split) == 4

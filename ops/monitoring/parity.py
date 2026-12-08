#!/usr/bin/env python3
"""Compare old and new monitoring stores during the Task 15 parity window."""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

OLD_NAMESPACE = "jammy-exp-obs"
NEW_NAMESPACE = "monitoring"
OLD_PORT = 18428
NEW_PORT = 18429
LABEL_QUERY = '{job=~"nats|postgres|kube-state-metrics|jammy"}'
JAMMY_QUERY = '{job="jammy"}'
IGNORED_LABELS = {"pod", "uid"}
LEGACY_NATS_FIELDS = {
    "gnatsd_varz_http_req_stats_gatewayz",
    "gnatsd_varz_http_req_stats_leafz",
    "gnatsd_varz_jetstream_stats_api_inflight",
}
DB_SESSION_FIELDS = {"pg_stat_activity_count", "pg_stat_activity_max_tx_duration"}
PARITY_JOBS_QUERY = 'count by (job) ({job=~"jammy|nats|postgres|kube-state-metrics|kubelet|cadvisor"})'
UP_JOBS_QUERY = "count by (job) (up)"
UP_QUERY = "up"

METRICS: tuple[tuple[str, str, str], ...] = (
    ("running_pods", 'sum(kube_pod_status_phase{phase="Running"})', "exact"),
    ("kube_pod_info", "count(kube_pod_info)", "exact"),
    ("jetstream_streams", "sum(jetstream_server_total_streams)", "exact"),
    ("jetstream_consumer_pending", "max(jetstream_consumer_num_pending)", "exact"),
    ("nats_connections", "sum(gnatsd_connz_num_connections)", "abs2"),
    ("pg_replication_lag", "max(pg_replication_lag_seconds)", "exact"),
    ("pg_replication_wal_lsn_diff", "count(pg_stat_replication_pg_wal_lsn_diff)", "exact"),
    ("ready_nodes", 'sum(kube_node_status_condition{condition="Ready",status="true"})', "exact"),
    ("nats_in_msgs_rate", "sum(rate(gnatsd_varz_in_msgs[5m]))", "rel15"),
)


class ParityError(RuntimeError):
    """An endpoint or parity check failed."""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--run", action="store_true", help="run API comparisons (default is a dry run)")
    mode.add_argument("--dry-run", action="store_true", help="print the planned comparison without querying")
    parser.add_argument("--old-url", help="direct old VictoriaMetrics base URL for offline checks")
    parser.add_argument("--new-url", help="direct new VictoriaMetrics base URL for offline checks")
    parser.add_argument("--site-a-label-migration", action="store_true",
                        help="validate new A labels and compare active series at the same time")
    parser.add_argument("--old-namespace", default=OLD_NAMESPACE)
    parser.add_argument("--new-namespace", default=NEW_NAMESPACE)
    parser.add_argument("--old-service", default="vm")
    parser.add_argument("--new-service", default="vm")
    parser.add_argument("--samples", type=int, default=35)
    parser.add_argument("--interval-seconds", type=int, default=60)
    parser.add_argument("--kubeconfig", help="optional kubeconfig for the two read-only port-forwards")
    parser.add_argument("--output-dir", help="directory for CSV, JSON comparisons, and port-forward logs")
    args = parser.parse_args()
    if bool(args.old_url) != bool(args.new_url):
        parser.error("--old-url and --new-url must be provided together")
    if args.samples < 1:
        parser.error("--samples must be at least 1")
    if args.interval_seconds < 0:
        parser.error("--interval-seconds cannot be negative")
    return args


def explain_dry_run(args: argparse.Namespace) -> int:
    if args.old_url:
        endpoint_plan = "use the supplied local VictoriaMetrics endpoints"
    else:
        endpoint_plan = (
            f"start kubectl port-forwards for {args.old_namespace}/svc/{args.old_service} "
            f"on localhost:{OLD_PORT} and {args.new_namespace}/svc/{args.new_service} "
            f"on localhost:{NEW_PORT}"
        )
    print("DRY RUN: no Kubernetes or VictoriaMetrics requests will be sent.")
    print(f"Would {endpoint_plan}.")
    print(f"Would compare {args.samples} samples at {args.interval_seconds}s intervals.")
    print("Checks: job counts and up values, eight gauges and one rate, then labels at samples 1, 16, and 31.")
    print(f"Label comparison ignores pod and uid and normalizes namespace values {args.old_namespace}/{args.new_namespace}.")
    if args.site_a_label_migration:
        print("Site A label migration: check canonical labels and compare one shared instant.")
    print("Evidence: results.csv, per-sample metric JSON, and label diff JSON files.")
    return 0


def choose_output_dir(requested: str | None) -> Path:
    if requested:
        path = Path(requested).expanduser().resolve()
        path.mkdir(parents=True, exist_ok=True)
        return path
    scratch_root = Path(os.environ.get("TASK15_SCRATCH_ROOT", tempfile.gettempdir()))
    return Path(tempfile.mkdtemp(prefix="task15-parity-", dir=scratch_root))


def ensure_port_free(port: int) -> None:
    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError as exc:
            raise ParityError(f"localhost port {port} is already in use") from exc


def start_port_forward(
    namespace: str, service: str, port: int, output_dir: Path, name: str, kubeconfig: str | None
) -> subprocess.Popen[bytes]:
    ensure_port_free(port)
    log_file = (output_dir / f"{name}-port-forward.log").open("wb")
    command = ["kubectl"]
    if kubeconfig:
        command.extend(["--kubeconfig", kubeconfig])
    command.extend(["-n", namespace, "port-forward", f"svc/{service}", f"{port}:8428"])
    try:
        return subprocess.Popen(command, stdout=log_file, stderr=subprocess.STDOUT)
    finally:
        log_file.close()


def stop_child(process: subprocess.Popen[bytes] | None) -> None:
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def http_json(url: str, params: list[tuple[str, str]] | None = None, timeout: int = 15) -> Any:
    request_url = url
    if params:
        request_url += "?" + urllib.parse.urlencode(params)
    request = urllib.request.Request(request_url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.load(response)
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
        raise ParityError(f"request failed for {urllib.parse.urlsplit(url).path or '/'}: {exc}") from exc


def wait_for_endpoint(base_url: str, process: subprocess.Popen[bytes] | None, label: str) -> None:
    deadline = time.monotonic() + 60
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            raise ParityError(f"{label} port-forward exited early")
        try:
            response = http_json(f"{base_url.rstrip('/')}/api/v1/query", [("query", "up")], timeout=3)
            if response.get("status") == "success":
                return
        except ParityError as exc:
            last_error = exc
        time.sleep(1)
    raise ParityError(f"timed out waiting for {label} endpoint: {last_error}")


def api_query(base_url: str, expression: str, at: str | None = None) -> list[dict[str, Any]]:
    params = [("query", expression)]
    if at is not None:
        params.append(("time", at))
    response = http_json(f"{base_url.rstrip('/')}/api/v1/query", params)
    if response.get("status") != "success":
        raise ParityError(f"query failed: {expression}")
    return response.get("data", {}).get("result", [])


def scalar_value(base_url: str, expression: str) -> float:
    result = api_query(base_url, expression)
    if len(result) != 1:
        raise ParityError(f"expected one value for {expression}; got {len(result)}")
    return float(result[0]["value"][1])


def job_counts(base_url: str, expression: str) -> dict[str, int]:
    result = api_query(base_url, expression)
    counts: dict[str, int] = {}
    for row in result:
        job = row.get("metric", {}).get("job")
        if job is None:
            raise ParityError(f"query omitted job label: {expression}")
        counts[str(job)] = int(float(row["value"][1]))
    return counts


def all_up(base_url: str) -> bool:
    result = api_query(base_url, UP_QUERY)
    return bool(result) and all(float(row["value"][1]) == 1 for row in result)


def metric_checks(old_url: str, new_url: str) -> dict[str, tuple[float, float, bool]]:
    comparisons: dict[str, tuple[float, float, bool]] = {}
    for name, expression, tolerance in METRICS:
        old_value = scalar_value(old_url, expression)
        new_value = scalar_value(new_url, expression)
        if tolerance == "exact":
            passed = old_value == new_value
        elif tolerance == "abs2":
            passed = abs(old_value - new_value) <= 2
        else:
            scale = max(abs(old_value), abs(new_value))
            passed = old_value == new_value if scale == 0 else abs(old_value - new_value) / scale <= 0.15
        comparisons[name] = (old_value, new_value, passed)
    return comparisons


def normalized_series(values: list[dict[str, str]], namespaces: set[str]) -> list[dict[str, str]]:
    normalized: list[dict[str, str]] = []
    for value in values:
        labels = {key: item for key, item in value.items() if key not in IGNORED_LABELS}
        if labels.get("namespace") in namespaces:
            labels["namespace"] = "monitoring-stack"
        normalized.append(dict(sorted(labels.items())))
    return sorted(normalized, key=lambda item: json.dumps(item, sort_keys=True))


def series(base_url: str, matcher: str) -> list[dict[str, str]]:
    response = http_json(
        f"{base_url.rstrip('/')}/api/v1/series", [("match[]", matcher)]
    )
    if response.get("status") != "success":
        raise ParityError(f"series lookup failed for {matcher}")
    return response.get("data", [])


def migration_differences(
    old: list[dict[str, str]],
    new: list[dict[str, str]],
    namespaces: set[str],
) -> tuple[list[dict[str, str]], list[dict[str, str]], list[dict[str, str]]]:
    for row in new:
        target = {"postgres": "postgres", "kube-state-metrics": "kube-state-metrics",
                  "nats": row.get("nats_server"), "jammy": row.get("pod")}.get(row["job"])
        if row.get("site") != "jammy-a" or not target or row.get("target") != target:
            raise ParityError(f"invalid new labels for {row['job']}/{row.get('__name__')}")
    if any(row.get("site", "jammy-a") != "jammy-a" for row in old):
        raise ParityError("legacy comparison includes a different site")

    def comparison_set(rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
        base = [{k: v for k, v in row.items() if k not in {"site", "target"}} for row in rows]
        return {json.dumps(row, sort_keys=True): row for row in normalized_series(base, namespaces)}

    def session_key(row: dict[str, str]) -> tuple[str | None, ...]:
        return tuple(row.get(label) for label in ("job", "__name__", "instance", "datname"))

    def diff(
        first: dict[str, dict[str, str]], second: dict[str, dict[str, str]], legacy: bool,
    ) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
        other_sessions = {session_key(row) for row in second.values() if row["job"] == "postgres"}
        changes, expected = [], []
        for key in sorted(first.keys() - second.keys()):
            row = first[key]
            metric = row.get("__name__")
            cached_nats = legacy and row["job"] == "nats" and metric in LEGACY_NATS_FIELDS
            same_db_scope = (row["job"] == "postgres" and metric in DB_SESSION_FIELDS
                             and session_key(row) in other_sessions)
            (expected if cached_nats or same_db_scope else changes).append(row)
        return changes, expected

    old_set, new_set = comparison_set(old), comparison_set(new)
    only_old, expected_old = diff(old_set, new_set, legacy=True)
    only_new, expected_new = diff(new_set, old_set, legacy=False)
    return only_old, only_new, expected_old + expected_new


def label_check(
    old_url: str,
    new_url: str,
    output_dir: Path,
    sample_index: int,
    namespaces: set[str],
    site_a_migration: bool = False,
) -> tuple[bool, str]:
    at = None
    if site_a_migration:
        at = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=45)).isoformat()
        old_raw = [row["metric"] for row in api_query(old_url, LABEL_QUERY, at)]
        new_raw = [row["metric"] for row in api_query(new_url, LABEL_QUERY, at)]
    else:
        old_raw = series(old_url, LABEL_QUERY)
        new_raw = series(new_url, LABEL_QUERY)
    jammy_rows = [row for row in old_raw + new_raw if row.get("job") == "jammy"]
    required = {"pod", "node", "component", "namespace"}
    if not jammy_rows or any(not required.issubset(row) for row in jammy_rows):
        return False, "job=jammy series must include pod,node,component,namespace labels"
    old_normalized = normalized_series(old_raw, namespaces)
    new_normalized = normalized_series(new_raw, namespaces)
    old_file = output_dir / f"series-old-{sample_index + 1:02d}.json"
    new_file = output_dir / f"series-new-{sample_index + 1:02d}.json"
    diff_file = output_dir / f"series-diff-{sample_index + 1:02d}.json"
    old_file.write_text(json.dumps(old_normalized, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    new_file.write_text(json.dumps(new_normalized, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    old_set = {json.dumps(row, sort_keys=True) for row in old_normalized}
    new_set = {json.dumps(row, sort_keys=True) for row in new_normalized}
    only_old = [json.loads(row) for row in sorted(old_set - new_set)]
    only_new = [json.loads(row) for row in sorted(new_set - old_set)]
    report: dict[str, Any] = {"only_old": only_old, "only_new": only_new}
    if site_a_migration:
        only_old, only_new, expected = migration_differences(old_raw, new_raw, namespaces)
        report = {"only_old": only_old, "only_new": only_new, "expected_differences": expected,
                  "evaluated_at": at}
    diff_file.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    if only_old or only_new:
        return False, f"label diff saved to {diff_file.name}"
    return True, f"labels match; diff saved to {diff_file.name}"


def compare_sample(
    old_url: str,
    new_url: str,
    output_dir: Path,
    sample_index: int,
    namespaces: set[str],
    site_a_migration: bool = False,
) -> tuple[bool, str, dict[str, Any]]:
    old_up_jobs = job_counts(old_url, UP_JOBS_QUERY)
    new_up_jobs = job_counts(new_url, UP_JOBS_QUERY)
    if not all_up(old_url) or not all_up(new_url):
        raise ParityError("one or more up series is not 1")
    if old_up_jobs.get("vm") != 2 or new_up_jobs.get("vm") != 3:
        raise ParityError(
            f"vm job counts are old={old_up_jobs.get('vm')} and new={new_up_jobs.get('vm')}; expected 2 and 3"
        )
    old_other = {key: value for key, value in old_up_jobs.items() if key != "vm"}
    new_other = {key: value for key, value in new_up_jobs.items() if key != "vm"}
    if old_other != new_other:
        raise ParityError(f"count by job up differs: old={old_up_jobs}, new={new_up_jobs}")

    old_counts = job_counts(old_url, PARITY_JOBS_QUERY)
    new_counts = job_counts(new_url, PARITY_JOBS_QUERY)
    if old_counts.keys() != new_counts.keys():
        raise ParityError(f"non-vm job series sets differ: old={old_counts}, new={new_counts}")
    for job, old_count in old_counts.items():
        new_count = new_counts[job]
        denominator = max(abs(old_count), abs(new_count), 1)
        if abs(old_count - new_count) / denominator > 0.02:
            raise ParityError(f"job {job} series count differs by more than 2%: {old_count} vs {new_count}")

    comparisons = metric_checks(old_url, new_url)
    failed_metrics = [name for name, (_old, _new, passed) in comparisons.items() if not passed]
    if failed_metrics:
        raise ParityError(f"metric values differ: {', '.join(failed_metrics)}")

    detail: dict[str, Any] = {
        "old_up_by_job": old_up_jobs,
        "new_up_by_job": new_up_jobs,
        "old_series_by_job": old_counts,
        "new_series_by_job": new_counts,
        "metrics": {
            name: {"old": old, "new": new, "pass": passed}
            for name, (old, new, passed) in comparisons.items()
        },
    }
    if sample_index in (0, 15, 30):
        labels_ok, label_detail = label_check(
            old_url, new_url, output_dir, sample_index, namespaces, site_a_migration,
        )
        detail["labels"] = {"pass": labels_ok, "detail": label_detail}
        if not labels_ok:
            raise ParityError(label_detail)
    return True, "all parity checks passed", detail


def main() -> int:
    args = parse_args()
    if not args.run:
        return explain_dry_run(args)

    output_dir = choose_output_dir(args.output_dir)
    print(f"Evidence directory: {output_dir}", flush=True)
    old_forward: subprocess.Popen[bytes] | None = None
    new_forward: subprocess.Popen[bytes] | None = None
    failures = 0
    failure_streak = 0
    old_url = args.old_url
    new_url = args.new_url

    try:
        if not old_url:
            old_forward = start_port_forward(args.old_namespace, args.old_service, OLD_PORT, output_dir, "old", args.kubeconfig)
            new_forward = start_port_forward(args.new_namespace, args.new_service, NEW_PORT, output_dir, "new", args.kubeconfig)
            old_url = f"http://127.0.0.1:{OLD_PORT}"
            new_url = f"http://127.0.0.1:{NEW_PORT}"

        wait_for_endpoint(old_url, old_forward, "old")
        wait_for_endpoint(new_url, new_forward, "new")
        csv_path = output_dir / "results.csv"
        with csv_path.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=["sample", "started_at", "result", "detail", "old_vm_up", "new_vm_up"])
            writer.writeheader()
            for sample_index in range(args.samples):
                started_at = dt.datetime.now().astimezone().isoformat(timespec="seconds")
                detail: dict[str, Any] = {}
                try:
                    passed, message, detail = compare_sample(
                        old_url,
                        new_url,
                        output_dir,
                        sample_index,
                        {args.old_namespace, args.new_namespace},
                        args.site_a_label_migration,
                    )
                    result = "PASS" if passed else "FAIL"
                    failure_streak = 0
                except (ParityError, KeyError, ValueError, TypeError) as exc:
                    result = "FAIL"
                    message = str(exc)
                    failures += 1
                    failure_streak += 1
                    detail = {"error": message}
                    if failure_streak > 2:
                        raise ParityError(f"more than two consecutive samples failed: {message}") from exc
                detail_path = output_dir / f"sample-{sample_index + 1:02d}.json"
                detail_path.write_text(json.dumps(detail, indent=2, sort_keys=True) + "\n", encoding="utf-8")
                old_vm_count = detail.get("old_up_by_job", {}).get("vm", "")
                new_vm_count = detail.get("new_up_by_job", {}).get("vm", "")
                writer.writerow(
                    {
                        "sample": sample_index + 1,
                        "started_at": started_at,
                        "result": result,
                        "detail": message,
                        "old_vm_up": old_vm_count,
                        "new_vm_up": new_vm_count,
                    }
                )
                stream.flush()
                print(f"sample {sample_index + 1}/{args.samples}: {result} - {message}", flush=True)
                if sample_index + 1 < args.samples and args.interval_seconds:
                    time.sleep(args.interval_seconds)

        if failures:
            print(f"FAIL: {args.samples - failures}/{args.samples} samples passed; see {csv_path}", file=sys.stderr)
            return 1
        print(f"PASS: {args.samples}/{args.samples} samples passed; results are in {csv_path}")
        return 0
    except (ParityError, OSError, subprocess.SubprocessError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        stop_child(new_forward)
        stop_child(old_forward)


if __name__ == "__main__":
    raise SystemExit(main())

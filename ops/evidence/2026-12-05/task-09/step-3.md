# Task 9 - Step 3 evidence

Date: 2026-12-06 (Asia/Seoul)
Repository: cloud4-final/jammy-application
Branch: YangJunMan/t09-k3s-grace
Executor: Sonnet live-step worker (task plan §7)
Plan: Final-Project/docs/superpowers/plans/2026-12-05-ha-dr/task-09.md §7.4

## Commands run

Commands followed §7.4 in Bash with `set -o pipefail`: the live-step setup and preflight; a 600-second load run at the D23 conditional rate; a Ready-state check and timed `virsh destroy app-a2` probe whose script restarted the VM; then VM, node, deployment, pod, and load-result checks. The run was collected and judged after clients ended.

## Output summary

The node became NotReady after 22.9 seconds, within the 25-second limit. The control POST had zero failures. Target 31801 returned only HTTP 202 (22,288 responses). `ingest-a2` on target 31802 was pinned to `app-a2`; its outage lasted 35.1 seconds, with 210 no-response requests, and 31802 returned to HTTP 202 after recovery. `app-a2` became Ready 35.8 seconds after restart and its deployments became Available 48.1 seconds after restart. The checker accepted Step 3 under the plan's judged criteria.

## Deviations and limits

The load used 10 MB/s per target under D23; the plan's standard 20 MB/s per target was not measured. Target 31802 failures were recorded but not judged, as specified by §7.4; the retry-client criterion was not measured. The guard fired once after the clients had finished and was a false positive. The VM was restarted successfully, and the post-run state had all 15 application pods Running.

## Changed live state

Step 3 left no additional live configuration change. `app-a2` was restarted and returned to Running; the Step 2 grace settings remained in place.

## Raw evidence

Raw root: `docs/measurements/raw/2026-12-05-ha-dr/task-09/`

- `step3/summary.md`
- `step3/step3-summary.json`
- `step3/step3-probe.jsonl`
- `step3/fault-start.log`, `step3/after-checks.log`, and `step3/final-compare.log`

# Task 9 - Step 2 evidence

Date: 2026-12-06 (Asia/Seoul)
Repository: cloud4-final/jammy-application
Branch: YangJunMan/t09-k3s-grace
Executor: Sonnet live-step worker (task plan §7)
Plan: Final-Project/docs/superpowers/plans/2026-12-05-ha-dr/task-09.md §7.3

## Commands run

Commands followed §7.3 in Bash with `set -o pipefail`: the live-step setup and preflight; a 900-second load run; per-server `ops/k3s/apply-grace.sh` calls in order for `cp-a1`, `cp-a2`, and `cp-main`; configuration backup/hash, grace flag, journal, readyz, node readiness and etcd health checks after each apply; load checks between applies; then collection and judging, followed by the 300-second observation run and its collection/judging. The apply output was `ALL OK` for all three servers.

## Output summary

The accepted `step2r2` run recorded 310 judged posts, `post_failed=0`, `result_failed=0`, and only HTTP 202 responses on both ingest targets. The 31801 target returned 32,904 HTTP 202 responses and the 31802 target returned 32,903. In the observation run, both targets also returned only HTTP 202. Peak `js-a2` NATS RSS was 984 MiB. During the accepted run, all 404 leader polls had a leader: `raw-a1` stayed on `js-a1`, `raw-a2` stayed on `js-main`, and the metadata leader stayed on `js-a2`.

## Run history and limits

The first Step 2 attempt ran at 20 MB/s per target (40 MB/s total). `js-a2` reached 7.78 GB RSS and was OOM-killed; `ingest-a2` returned 503s. The executor reverted `cp-a2`; `cp-a1` remained at a 20-second grace. The incident investigation is in `incident/incident-note.md`. The D22 memory drop-in was then installed on the three NATS nodes; its summary is `d22/summary.md`.

A later resume stopped before applying any additional server after its pre-apply load check observed 277 503s from `ingest-a2`. The D23 rerun stepped down the raw-stream leaders before repeating the measured run. The metadata leader could not be stepped down because the available NATS credentials had no system account. Under D23, the accepted run used 10 MB/s per target; the planned 20 MB/s per target limit was not retested after the OOM incident. Step 2 therefore passes at the D23 conditional rate only.

## Changed live state

`/etc/rancher/k3s/config.yaml` on `cp-a1`, `cp-a2`, and `cp-main` has `node-monitor-grace-period=20s`. The D22 `mem.conf` memory drop-in is present on `js-a1`, `js-a2`, and `js-main`.

## Raw evidence

Raw root: `docs/measurements/raw/2026-12-05-ha-dr/task-09/`

- `step2r/summary.md` and the `step2r/step2r2-mon/` run logs
- `incident/incident-note.md` (first attempt and OOM investigation)
- `d22/summary.md` (memory drop-in change)

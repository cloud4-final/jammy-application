# Task 9 - Step 4 evidence

Date: 2026-12-06 (Asia/Seoul)
Repository: cloud4-final/jammy-application
Branch: YangJunMan/t09-k3s-grace
Executor: Sonnet live-step worker (task plan §7)
Plan: Final-Project/docs/superpowers/plans/2026-12-05-ha-dr/task-09.md §7.6

## Commands run

Commands followed §7.6 in Bash with `set -o pipefail`: the live-step setup and preflight; a 360-request HTTP probe during `ops/k3s/apply-grace.sh cp-b2`; then probe, pod restart-count, backup-hash, readyz, node-readiness, and post-compare checks. No site A load was used, as specified for this single-server apply.

## Output summary

The `cp-b2` apply ran from 19:21:32 to 19:22:29 KST, exited 0, and printed `ALL OK: apply cp-b2`. The probe recorded 360 lines with zero non-200 responses and no gap over 3 seconds. The pod restart-count diff was empty; the configuration backup SHA matched its pre-apply value; readyz returned `ok`, all three nodes were Ready, and NodePort 30080 returned HTTP 200. The later post-compare showed only known differences.

## Deviations and limits

The first post-compare ran while the restarted `containerd` and `k3s-server` processes were younger than the compare script's 600-second age filter, so those process entries were temporarily absent. A later comparison after the filter interval showed only known differences. The prior cleanup command self-matched its `pgrep` pattern and did not remove the task directories; Step 5 performs the specified process check and cleanup.

## Changed live state

`/etc/rancher/k3s/config.yaml` on `cp-b2` has `node-monitor-grace-period=20s`. No revert was needed.

## Raw evidence

Raw root: `docs/measurements/raw/2026-12-05-ha-dr/task-09/`

- `step4/summary.md`
- `step4/cp-b2-apply.log`
- `step4/b-probe.txt`
- `step4/post-compare2.txt`

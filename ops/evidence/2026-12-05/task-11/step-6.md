# Task 11 Step 6 — Cleanup and Baseline Comparison

Date: 2026-12-06 (Asia/Seoul)
Run: `20261206-181355`
Status: isolated drill cleanup passed; baseline compare ran and returned exit 1 on non-`site-b.txt` differences, which are reported to the lead without classification.

## Expected vs actual

| Check | Expected | Actual |
|---|---|---|
| `drill-isolated.sh down` | Remove only the `jammy-drill` k3d cluster and isolated Compose environment | Exit 0; raw cleanup log saved. |
| Isolated Docker containers | Empty `docker ps -a --filter name=jammy-drill -q` | Empty. |
| Isolated Docker volumes | Empty `docker volume ls -q --filter name=jammy-drill` | Empty. |
| Isolated k3d cluster | `k3d cluster list | grep -c jammy-drill` returns 0 | 0. |
| Own 16444 tunnel readiness | Tunnel to `jammy-main` ready before compare | A pre-existing tunnel to `cp-main` stopped listening before this step launched its own tunnel. Own tunnel PID 850 was the listener; `/readyz` returned `ok` on try 2 (`READY=1`). It was terminated and its temporary kubeconfig scratch directory removed. The pre-existing tunnel was not terminated by this step. |
| Baseline compare | `compare.sh: no differences`, exit 0 | Exit 1 with differences in `baseline/hosts-state.json`, `baseline/k3s-config/cp-a1.files`, `cp-a1.yaml`, `cp-a2.files`, `cp-a2.yaml`, `cp-main.files`, and `cp-main.yaml`. No `site-b.txt` diff was present, including the protected `db_b2 replication`, `db-b2 recovery`, and `js-b1 leafnode` sections. Other differences are left unjudged and are included verbatim in the coordinator ask. |
| `db-b2` recovery check | `select pg_is_in_recovery()` returns `t` | `t`, SSH command exit 0. |

## Commands and raw evidence

The isolated cleanup was run with `ops/dr/drill-isolated.sh down`. The three empty checks were then run and saved. Baseline collection used a task-owned tunnel on port 16444, with a temporary kubeconfig copied from `~/.kube/site-a/kubeconfig` after changing only the API port from 16443 to 16444. The compare command was `KUBECONFIG_A="$KC" ops/baseline/compare.sh --except ops/baseline/exceptions/test-mode.tsv "$BASE"`. The tunnel process was started by this step and only that PID was terminated. The additional `db-b2` query was read-only.

No live resources were changed; the local Task 11 drill environment was removed as required. The compare differences other than `site-b.txt` are preserved as produced and were not classified here.

Raw artifacts are under `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-181355/`:

- `step-6-down-console.log`
- `step-6-down-checks.txt`
- `step-6-tunnel-ssh.log`
- `step-6-tunnel-readiness.txt`
- `step-6-baseline-compare.log`
- `step-6-db-b2-recovery.txt`

# Task 9 - Step 1 evidence

Date: 2026-12-05 (Asia/Seoul)
Repository: cloud4-final/jammy-application
Branch: YangJunMan/t09-k3s-grace. Step 1 ran on origin/ha-dr/integration at 0124759b031bab1284044fc351f2a1a6e88a7cba; the branch was later rebased onto a3e960b3b84ddd0cbaacc692645680fd4d095c50.
Implementation commit: ca7148ef7f0623fa425115d561d8b68d953e31cd after the rebase (70bbb31afe9d547c3a33c0cccbda483a59b6bb9d before it; ops/k3s is identical) (feat(ops): add k3s node-monitor-grace-period apply and revert scripts).

## Scope

Added the offline checker, apply/revert scripts, and README under ops/k3s/. No live site hosts were contacted or changed. The rehearsal used only the task's t9 k3d cluster; it was deleted after the final measurement. Other clusters observed in preflight remained untouched.

## Offline verification

Commands, each run in Bash with set -o pipefail:

    ops/k3s/test-grace.sh
    echo exit=$?
    shellcheck ops/k3s/*.sh
    echo exit=$?

The test was first run before the implementation existed and failed as expected with "not ok: apply one server: exit 1, want 0" and "apply-grace.sh: No such file or directory". After implementation, all 12 checks passed and the last line was "ALL TESTS PASSED" (exit 0). ShellCheck printed no output (exit 0).

## k3d rehearsal

All rehearsal commands ran in Bash with set -o pipefail. KUBECONFIG=$(k3d kubeconfig write t9) was exported in the same Bash session as each local kubectl measurement.

Cluster command:

    k3d cluster create t9 --servers 3 --agents 1 --image rancher/k3s:v1.37.2-k3s1 --no-lb \
      --k3s-arg '--disable=traefik@server:*' --kubeconfig-update-default=false --wait --timeout 300s

The first rehearsal had two measurement attempts requiring recovery. The first measurement shell omitted KUBECONFIG and queried localhost:8080; that run was invalid. After correcting the shell environment, the default measurement returned API ServiceUnavailable and notready_seconds=131.9, outside the expected 40-60 second range. The measurement script restarted the agent, and the Ready check passed. Following coordinator direction, I deleted that t9 cluster, waited for the Task 5 jammy-ha-k3d rehearsal to stop and 1-minute load to fall below 15, and ran the complete rehearsal once more. I did not modify the unrelated clusters.

Retry start snapshot (retry-preflight-check-001.log): docker ps running count 9; k3d cluster list showed only the idle ha-dr-rollback-10759 cluster (1 server, 0 agents); no jammy-ha-k3d or jammy-helm containers; 1-minute load 11.74.

Retry results:

| Check | Result |
|---|---|
| k3d cluster create t9 | Created successfully with 3 servers and 1 agent; exit 0 |
| Server rehearsal config | All three server config hashes were 310476c687233c9dcf7bed412f4cdd474f312551e961aa442eb88ef65545dc4b; all four nodes reached Ready |
| Default detection before apply | notready_seconds=45.2 (expected 40-60) |
| Apply to all 3 servers | ALL OK: apply k3d-t9-server-0 k3d-t9-server-1 k3d-t9-server-2; exit 0; readiness and etcd health checks passed after each restart |
| Detection with 20s grace | notready_seconds=19.0 (expected <=25); agent returned Ready |
| Repeated apply | Exit 0; "already apply: no restart" appeared 3 times |
| Revert on all 3 servers | ALL OK: revert k3d-t9-server-0 k3d-t9-server-1 k3d-t9-server-2; exit 0; readiness and etcd health checks passed after each restart |
| Config restoration | Post-revert SHA-256 output matched all three pre-apply hashes; diff exit 0 with no output |
| Default detection after revert | notready_seconds=45.0 (expected 40-60); agent returned Ready |
| Cleanup | k3d cluster delete t9 succeeded; final k3d cluster list contained no clusters and no t9 |

Commands exercised on retry (each block ran in Bash with set -o pipefail):

    export KUBECONFIG=$(k3d kubeconfig write t9)
    kubectl wait --for=condition=Ready node --all --timeout=180s

    export KUBECONFIG=$(k3d kubeconfig write t9)
    bash "$LOG/measure.sh"                         # default, before apply

    export GRACE_EXEC=docker
    export GRACE_ETCD_NODES="k3d-t9-server-0 k3d-t9-server-1 k3d-t9-server-2"
    ops/k3s/apply-grace.sh $GRACE_ETCD_NODES

    export KUBECONFIG=$(k3d kubeconfig write t9)
    bash "$LOG/measure.sh"                         # with 20s grace

    export GRACE_EXEC=docker
    export GRACE_ETCD_NODES="k3d-t9-server-0 k3d-t9-server-1 k3d-t9-server-2"
    ops/k3s/apply-grace.sh $GRACE_ETCD_NODES        # idempotency check

    export GRACE_EXEC=docker
    export GRACE_ETCD_NODES="k3d-t9-server-0 k3d-t9-server-1 k3d-t9-server-2"
    ops/k3s/revert-grace.sh $GRACE_ETCD_NODES

    for i in 0 1 2; do docker exec k3d-t9-server-$i sha256sum /etc/rancher/k3s/config.yaml; done
    diff config-before-retry.sha config-after-revert-retry.sha

    export KUBECONFIG=$(k3d kubeconfig write t9)
    bash "$LOG/measure.sh"                         # default, after revert

    k3d cluster delete t9
    unset GRACE_EXEC GRACE_ETCD_NODES KUBECONFIG
    k3d cluster list

## Raw logs

Log directory: ops/evidence/2026-12-05/task-09/logs/. Filenames below are relative to this directory.

- Offline test: ops/evidence/2026-12-05/task-09/logs/offline-test-red.log, offline-test.log, shellcheck.log.
- Initial rehearsal and recovery: cluster-create.log, config-before.sha, nodes-ready.log, measure.sh, measure-default-invalid-no-kubeconfig.log, measure-default-out-of-range-first-run.log, nodes-ready-before-measure.log, config-current-before-measure.yaml, cluster-delete-first-run.log, k3d-list-after-delete.log, docker-ps-initial-names.log, retry-start-preflight.log.
- Retry preflight and execution: retry-preflight-check-001.log, cluster-create-retry.log, config-before-retry.sha, nodes-ready-retry.log, measure-default-retry.log, apply-retry.log, measure-20s-retry.log, apply-idempotent-retry.log, revert-retry.log, config-after-revert-retry.sha, measure-reverted-retry.log, cluster-delete-retry.log, k3d-list-after-retry-delete.log.

All raw logs are under ops/evidence/2026-12-05/task-09/logs/.

Live Steps 2-4 were not run in Step 1. The implementation commit is ca7148ef7f0623fa425115d561d8b68d953e31cd (pre-rebase 70bbb31afe9d547c3a33c0cccbda483a59b6bb9d).

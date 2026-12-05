# Task 5 Step 4 verification

Date: 2026-12-05

## Results

- **4a — Helm tests and schema checks:** passed. `make helm-test` reported 103/103 unit tests, strict lint passed for MVP and split, and rendered manifests validated 23/23 and 26/26. Evidence: `logs/step-4a-helm-test.log`.
- **4b — site values:** passed. Site A validated 35/35 resources and site B 16/16; strict lint passed for both. Evidence: `logs/step-4b-kubeconform.log`.
- **4c — k3d smoke:** the original split arm with DynamoDB lease mode remains blocked by the known dispatcher bug described below. A chart smoke rerun with `LEASE_MODE=disabled` passed: both MVP and split finished with every pod `Running 1/1`; the run exited 0. Evidence: `logs/step-4c-lease-disabled.log`.
- **4d — cordon and upgrade rehearsal:** passed. Every deployment rolled out after cordoning `agent-0`; `ROLLOUT_SECONDS=55 PENDING_PODS=0 PODS_ON_CORDONED_NODE=0`, followed by `K3D_HA_UPGRADE=PASS` and `exit=0`. Evidence: `logs/step-4d-k3d-ha-upgrade.log`.

## 4c attempt history and smoke fixes

The preceding attempts and diagnostics are retained under `logs/`:

| Artifact | Result |
|---|---|
| `step-4-wait-preflight.log`, `step-4c-preflight*.log`, `step-4c-wait-after-*.log` | Preflight and dependency-startup attempts, including earlier API/TLS readiness delays and port checks. They do not indicate changes to another lead's clusters or containers. |
| `step-4c-k3d-smoke-first-attempt.log` | Reached image import, then failed because the k3d node command invoked `kubectl kubectl` (`unknown command "kubectl"`). |
| `step-4c-k3d-smoke.log` | MVP became ready; split startup hit a Kubernetes API TLS handshake timeout while creating the smoke Secret. |
| `step-4c-k3d-smoke-second-attempt.log` | MVP became ready; split did not reach dispatcher availability (`0/2`). Events also showed missing `NATS_URL_A1` and `NATS_URL_A2` Secret keys. |
| `step-4c-k3d-smoke-third-attempt.log` | MVP became ready; split timed out with dispatcher availability `0/2` and readiness failures. |
| `step-4c-k3d-smoke-final.log`, `step-4c-failure-diagnostics*.log` | MVP became ready; split dispatcher stayed `0/2`. The captured dispatcher warnings repeatedly reported `Lease renewal failed` with `error_type="*smithy.OperationError"`. |
| `step-4c-lease-disabled.log`, `step-4c-lease-disabled-dispatcher*.log` | The lease-disabled rerun passed. The first log watcher got a connection refusal; a second shell then captured dispatcher logs from the live split cluster before cleanup. Its `kubectl logs` call exited 0 with no log lines, so no full error was present in this rerun. |

The k3d image import command printed containerd `content digest ... not found` errors on some nodes during the runs, then reported all eight images imported. The workload checks passed for the completed runs; the import warnings remain visible in their logs.

The three smoke-only fixes already on this branch were:

| Commit | Change |
|---|---|
| `62917c3e0f9deaa84081c0b492c2dce01b4b6122` | Call `kubectl` directly for k3s v1.37 images. |
| `ddb721acb67b53e983325f174a1ef2d96148beed` | Add per-instance NATS URL keys to the smoke Secret. |
| `a7302ae175ff018f13494de3451c1b9602584aad` | Configure the split smoke arm for single-node NATS. |

For the successful 4c rerun, `k3d-smoke-lease-disabled.sh` is a copy of `deploy/helm/k3d-smoke.sh` with only the split-arm lease block changed to `LEASE_MODE=disabled`; the `global.nats.url` override remains. The exact change is recorded in `logs/step-4c-lease-disabled.diff`. The original smoke script and chart files were not changed. A temporary hard link under `deploy/helm/` let the evidence copy resolve the repository root; it was removed after the run.

## DynamoDB lease baseline ruling

The baseline comparison was **not run**. Before baseline setup, the coordinator ruled that the dispatcher error is a known pre-existing bug: the dispatcher does not send `TableName`, with the fix assigned to Task 7 Part D, and instructed this task to stop the baseline comparison. No `/private/tmp/t05-baseline` worktree was created, so there is no measured same/different baseline result.

> split arm with LEASE_MODE=dynamodb: blocked by Task 7 Part D (pre-existing TableName bug); re-run in Task 11/12 after Part D merges

The lease-disabled 4c rerun validates the chart and site-A lease mode. The split arm using DynamoDB lease mode must be rerun after Task 7 Part D merges.

## Isolation and cleanup

To preserve Lead 2's reserved ports 5432, 4222, 8333, 8000, and 9324, both runs used a temporary Compose override that removed published host ports; rendered Compose configuration showed no published-port services. The override and Docker wrapper were removed afterward. The run traps deleted the `jammy-helm-*` and `jammy-ha-k3d` clusters, containers, networks, and volumes created by this task. Post-run checks found no task-owned cluster/container/volume leftovers, and no listeners on the reserved ports. Other clusters and containers were not operated on.

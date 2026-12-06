# Task 11 Step 5 — k3d Preemption and Live B Read-Only Review

Date: 2026-12-06 (Asia/Seoul)
Run: `20261206-181355` (fresh run after the documented full reset; retry history also includes `20261206-153302`)
Image tag: `0.1.0-2fb1fd0` (from the saved run directory)
Status: COMPLETE; local preemption assertions and the live B capacity judgement passed after replaying the fixed revert tail.

## Retry after attempt 1

The first `preempt` attempt stopped at Helm standby installation because Helm used the default context and tried `localhost:8080`. The script now passes the drill kubeconfig explicitly to Helm in fix commit `739746b`; the failed attempt logs are preserved as `step-5-console-attempt1.log` and `helm-standby-attempt1.log`.

Following the lead's instruction, I reset only the partial Step 5 state: deleted k3d cluster `jammy-drill` and started Compose services `api-b` and `plantsim-b`. Before retrying, verification showed no k3d cluster, lease holder A at epoch 1, and pg-b in recovery with a streaming WAL receiver. The saved Compose state is in `step-5-reset-state.txt`.

## Reset after attempt 2

The second attempt installed the standby release and fake-Airflow filler, then stopped before S3 validation because `env/k3d.sh` still had Helm calls using the default context. The calls are now bound to `KUBECONFIG_B` in fix commit `0115c38`; the failed attempt logs are preserved as `step-5-console-attempt2.log`, `helm-standby-attempt2.log`, and `s3-attempt2.txt`.

Per the lead's reset direction, I deleted only k3d cluster `jammy-drill` and started Compose services `api-b`, `plantsim-b`, and `dispatcher-a`. Two read-only samples showed lease holder A at epoch 1 with expiry advancing from `1796547668` to `1796547673`, while pg-b remained in recovery with a streaming WAL receiver in both samples. No k3d cluster remained before the next attempt; `step-5-reset-attempt2-state.txt` records the reset.

## Attempt 3

With kubeconfig-bound Helm calls, the third `preempt` attempt completed the standby install, filler rollout, all three S3 paths, Jammy deployment readiness, the no-priority-class check, fake-Airflow preemption, and event checks. It stopped at the kube-system phase assertion: three pods were Running and the fourth, `helm-install-gateway-api-crd`, was a Succeeded pod owned by its completed Job. The seven `Preempted` events were all in `airflow-fake`; fake-Airflow had 9 of 14 replicas available, and all Jammy deployments were ready.

The script fix `9236d72` accepts kube-system pods in Running state or Succeeded state when owned by a Job; other non-Running pods still fail the assertion. `bash -n`, `shellcheck -x`, `git diff --check`, and a focused check against the captured kube-system pod JSON passed. The five live Site B SSH commands were not reached. Attempt 3 artifacts are preserved with the `-attempt3` suffix.

The partial Step 5 state remains up and has not been reset after attempt 3: k3d cluster `jammy-drill` remains, the lease holder is B at epoch 2, pg-b is primary, all Jammy deployments have their desired available replicas, fake-Airflow is at 9/14, and Compose `api-b`, `plantsim-b`, and `dispatcher-a` are stopped. `step-5-attempt3-state.txt` records this state.

## Lead interpretation

The lead ruled that the plan's “kube-system all Running” intent is no kube-system eviction: a Succeeded pod owned by a completed Job is not an eviction. The seven `Preempted` events all in `airflow-fake`, with the remaining kube-system pods Running, satisfy that intent. Fix commit `9236d72` implements this interpretation.

## Full reset and fresh up

Following the lead's instruction, I ran the fixed `drill-isolated.sh down` and verified that no `jammy-drill` containers, volumes, networks, or k3d cluster remained. I then ran `drill-isolated.sh up` in a new run directory with the unchanged application image tag `0.1.0-2fb1fd0`; later commits changed only drill scripts. The run printed `UP_OK`, lease holder A is at epoch 1, pg-b is in recovery and streaming, and there is no client, loadgen container, or k3d cluster. The reset and fresh-up outputs are in `step-5-full-reset-down.log`, `step-5-full-reset-verify.txt`, and `step-5-up-console.log` / `step-5-up-state.txt`.

Attempt history raw directory: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-153302/`

Current Step 5 run: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-181355/`

## Fresh run result and corrected revert

Attempt 4 (`20261206-181355`) completed the standby install, fake-Airflow rollout, all three S3 paths, active Jammy deployment readiness, the local priority-class check, fake-Airflow preemption, Preempted-event check, and kube-system check. Its tail then failed at `wait_for_fake_airflow`: the global environment had sourced `ops/dr/env/compose.sh`, so the revert used Compose stub functions instead of changing the k3d release. Lead diagnosis confirmed Helm was still at active revision 3 with the k3d dispatcher at 1; this was an environment-selection bug, not host capacity.

Fix commit `c6bdb2e` (`fix(ops): revert k3d preemption drill to standby`) runs the revert functions in a subshell sourcing `ops/dr/env/k3d.sh` with `KUBECONFIG_B=$RUN/kubeconfig` and `DR_EXTRA_VALUES=$RUN/values-k3d.yaml`. `bash -n`, `shellcheck -x ops/dr/drill-isolated.sh ops/dr/env/k3d.sh`, and `git diff --check` passed; the fix was pushed to `ha-dr/t11-dr`.

Per lead direction, I did not reset or rerun the checks that had already passed. I replayed the fixed revert tail in the existing run: `dr_dispatcher_b 0`, `dr_standby_b`, then the same 180-second fake-Airflow availability wait. Helm reached revision 4 with status `deployed`, the local k3d dispatcher was at 0 replicas, and fake-Airflow recovered to 14/14 within the 180-second limit. The raw transcript is `step-5-revert-tail-manual.log`; its first source diagnostic is preserved because the manual shell used the workstation's default zsh, while the k3d functions continued and the recorded revision, dispatcher, and recovery checks succeeded. No additional Helm revert was run.

The resulting `$RUN/preempt.txt` records `preempted=7` and `fake_airflow_replicas=14`. The seven Preempted events all belong to `airflow-fake`; the preemption snapshot had fake-Airflow at 9/14. All 10 active Jammy deployments were available at their target replicas, the local k3d priority snapshot listed 17 Jammy pods with an explicit `jammy-control` or `jammy-data` class and no `<none>` entries, and kube-system had three Running pods plus one Succeeded pod owned by a completed Job. The latter is the approved no-eviction interpretation recorded above.

The original `preempt` command exited before writing the final artifacts. After the corrected revert, `preempt.txt` was written by hand from the preserved event list and fake-Airflow manifest, and `live-b-readonly.txt` was produced by hand by running the five plan-specified SSH commands once each.

| Local k3d and S3 check | Expected | Actual |
|---|---|---|
| Missing S3 Secret | Exit 12 before takeover; lease and standby replicas unchanged | The `s3.txt` log contains `ERROR s3-secret-missing`; holder remained A at epoch 1, pg-b remained in recovery, and `standby-refusal.diff` is empty. |
| `--allow-no-s3` | Successful promotion with warning; archiver and portal-publisher replicas 0 | `s3.txt` contains the warning and `PROMOTED epoch=2`. `s3-zero-replicas.txt` shows portal-publisher at 0. The old selector `component in (archiver,portal-publisher)` missed the per-instance archiver labels, so `helm-rev2-s3-replicas.txt`, summarized from Helm revision 2's manifest, is the evidence that archiver-a1 and archiver-a2 were also at 0. A separate one-line `fix(ops)` commit corrects the selector to include `archiver-a1`, `archiver-a2`, and `portal-publisher`. |
| Secret created, plain promotion | Exit 0; archiver-a1/a2 at 1 and portal-publisher at 2 | `s3.txt` contains the second `PROMOTED epoch=2`; `active-deployments.txt` records archiver-a1/a2 at 1 and portal-publisher at 2. |
| Active Jammy deployments | Every deployment ready at target replicas | 10/10 deployment targets available before revert. |
| Jammy pod priority classes | Zero pods with `<none>` | 17 pods listed; all had `jammy-control` or `jammy-data`. |
| Fake-Airflow preemption | `available < replicas` | 9/14 available during the pressure snapshot. |
| Preempted events | At least one, all in `airflow-fake` | Seven; all seven were in `airflow-fake`. |
| kube-system | No eviction | Three Running pods; one Succeeded pod owned by its completed Job; no kube-system Preempted event. |
| Return to standby | Dispatcher 0 and fake-Airflow fully available within 180s | Helm revision 4 `deployed`, dispatcher 0, fake-Airflow 14/14 within the limit. |

## Live Site B read-only result

The five plan-specified `ssh -n cp-b2` read-only commands ran once each by hand; their unmodified output is in `live-b-readonly.txt`. No live state was changed and no IP address is copied into this evidence.

| Check | Expected | Actual |
|---|---|---|
| Airflow priority | `PRIO=0`, below `jammy-data` priority 900000 | Four `airflow-test` pods reported priority 0; the only PriorityClass objects listed were the two system classes. |
| app-b1 allocatable CPU minus requests | Sum into B capacity judgement | 6000m − 1300m = 4700m free. |
| app-b2 allocatable CPU minus requests | Sum into B capacity judgement | 4000m − 300m = 3700m free. |
| app-b1 allocatable memory minus requests | Sum into B capacity judgement | 14311916Ki − 2560Mi = 11416.48Mi free. |
| app-b2 allocatable memory minus requests | Sum into B capacity judgement | 8131760Ki − 384Mi = 7557.17Mi free. |
| Total free request capacity | At least 2600m CPU and 3200Mi memory means A replicas fit | 8400m CPU and 18973Mi memory after rounding down; **fits**. |
| Live B Jammy deployments and S3 Secret | Read-only snapshot | Three listed deployments, each 1/1 ready. The same pod snapshot showed three Jammy pods with `PC=<none>` and priority 0; Task 11 site-b values have not yet been applied live (Task 12). `jammy-meter-s3` was not listed in the live B Secret output, so a real promotion still needs that Secret or the approved `--allow-no-s3` path. |

Raw artifacts for the corrected run are under `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-181355/`, including `step-5-console.log`, `step-5-revert-tail-manual.log`, `active-deployments.txt`, `priority-pods.txt`, `fake-airflow-after.json`, `preempted-events.txt`, `kube-system-pods.json`, `preempt.txt`, `helm-rev2-s3-replicas.txt`, and `live-b-readonly.txt`. Earlier attempt logs and reset history remain under the `20261206-153302/` directory listed above. A read-only final check showed the Compose drill services running and the `jammy-drill` k3d server present; Step 6 cleanup has not been run.

# Task 11 Step 4 — B to A Failback and Epoch Realignment

Date: 2026-12-06 (Asia/Seoul)
Result: PASS
Step 4a ran against code commit `3f3c6d1`. Step 4b cleanup fix: `2fb1fd0` (`fix(ops): remove all drill compose profiles on down`). The fresh environment for Step 5 uses image tag `0.1.0-2fb1fd0`.

## Commands and runs

- `ops/dr/drill-isolated.sh b-to-a` ran in raw run `20261206-145025` and exited 0 with `FAILBACK_OK`.
- `ops/dr/drill-isolated.sh epoch-reset` ran in the same run. The expected misalignment rejection and epoch realignment assertions completed. Its cleanup failed because plain Compose `down` ignored the inactive `active` profile and left `jammy-drill-dispatcher-b-1` running.
- The separate cleanup fix commit `2fb1fd0` changed `down` to include the `active` and `build` profiles and `--remove-orphans`; `bash -n ops/dr/drill-isolated.sh` and `git diff --check` passed.
- The fixed `ops/dr/drill-isolated.sh down` exited 0. Verification found no `jammy-drill` containers, volumes, networks, or k3d cluster.
- The plan-required fresh `ops/dr/drill-isolated.sh up` exited 0 with `UP_OK run=20261206-153302`. The environment is left ready for Step 5; Step 5 itself was not started.

## Expected vs actual

| Check | Expected | Actual | Raw path |
|---|---|---|---|
| Failback preflight | Lease B at epoch 2; A streaming standby; B primary | Matched | `step-4-preflight-confirmed.txt` |
| B to A failback | Exit 0, `FAILBACK_OK`, takeover epoch 3 | Exit 0, `FAILBACK_OK`, epoch 3 | `b-to-a.log`, `step-4-b-to-a-console.log`, `b-to-a.env` |
| Switch time | `< 60 s` | `21.486 s` | `b-to-a.json` |
| Old B writes after takeover | `old_db_rows=0` | `0` | `old-writes-b.txt`, `b-to-a.json` |
| Lost instructions / split-brain writes | `0 / 0` | `0 / 0` | `b-to-a.json` |
| Step 4 SQS writes | Five B-to-A messages stored | Five prefix-matched rows; report total `sqs_rows=10` across phases | `sqs-ids.txt`, `db-ids.txt`, `b-to-a.json` |
| B after failback | Recovery and WAL streaming; B POST returns `503` | Both Step 4 script assertions passed | `step-4-b-to-a-console.log`, `b-to-a.log` |
| A fence after failback | Released at epoch 3 | Step 4 script assertion passed | `step-4-b-to-a-console.log`, `b-to-a.log` |
| Recreated low lease epoch | Promotion exit 20 with `EPOCH MISALIGNED lease=2 pg_max=3`; pg-b remains standby | Expected rejection observed; script proceeded to realignment | `epoch-reset-recreate.json`, `epoch-reset-denied.log`, `step-4-epoch-reset-console.log` |
| Epoch realignment | Exit 0, holder B epoch 4, B fence released | `PROMOTED epoch=4`; lease and fence assertions passed | `epoch-reset-realign.log`, `step-4-epoch-reset-console.log` |
| Epoch fencing probes | Epoch 3 POST `409 stale_epoch`; epoch 4 POST `202`; A POST `503` | All Step 4b assertions passed before cleanup | `step-4-epoch-reset-console.log`, `epoch-reset-realign.log` |
| Initial cleanup after epoch reset | No project resources remain | Failed: inactive-profile dispatcher kept `jammy-drill_default` in use | `step-4-epoch-reset-console.log` |
| Fixed cleanup | No `jammy-drill` containers, volumes, networks, or k3d cluster | None remained | `step-4-down-fixed-console.log`, `step-4-down-fixed-verify.txt` |
| Fresh Step 5 start state | A active, B streaming standby; no client or loadgen running | Lease A epoch 1; A primary; B recovery and streaming; no client or loadgen | `step-4-up-console.log`, `step-4-up-state.txt` |

## Known limits

- Run `20261206-145025` used the in-process `t_fail` value for `measure.py` and reported `switch_seconds=21.486`, but did not persist `T_FAIL` in `b-to-a.env`. This is fixed in `5578b47` (`fix(ops): persist failback t_fail measurement`). The result values were computed by the same `measure.py` report code, so the lead ruled that no rerun is needed; a rerun would require repeating Steps 2–3.
- Task 11 plan §8 Step 4b items 1–6 does not require lease renewal. The epoch 4 evidence is `PROMOTED epoch=4` in `epoch-reset-realign.log`, followed by the 409/202/503 fencing probes.

## Raw artifacts

Failback and epoch reset:

`/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-145025/`

Includes `step-4-preflight-confirmed.txt`, `b-to-a.log`, `step-4-b-to-a-console.log`, `b-to-a.env`, `b-to-a.json`, `old-writes-b.txt`, `sqs-ids.txt`, `db-ids.txt`, `b-to-a-sqs-drained.json`, `loadgen-b-to-a.log`, `epoch-reset-recreate.json`, `epoch-reset-denied.log`, `epoch-reset-realign.log`, `step-4-epoch-reset-console.log`, `step-4-down-fixed-console.log`, and `step-4-down-fixed-verify.txt`.

Fresh up for Step 5:

`/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-153302/`

Includes `step-4-up-console.log`, `step-4-up-state.txt`, `image-tag`, `lease-init.json`, `wire-mb-s.txt`, and `loadgen-rate.txt`.

Changed live state: none. No live cluster or VM was accessed; the isolated `jammy-drill` environment remains up with A active and B in streaming standby for Step 5.

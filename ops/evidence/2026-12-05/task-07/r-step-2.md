# Task 7 Part R Step 2 — e2e run

- Date: 2026-12-05
- Image base commit: `d99918fd159b5e3df92661b816f4e9d1a539703b`
- Raw log: `ops/evidence/2026-12-05/task-07/raw/r-step-2.log`

## Commands and result

- First run: `git diff d99918f..03d1278` changed only Step 1 evidence and `tests/e2e/test_faults.py`; it touched no app code under `apps/`, `tools/`, or `libs/`. Reused the images from `d99918f` by retagging them to `0.1.0-03d1278`. `make up-split APPS=1` exited 0. The approved pytest command without an arm override reported `1 passed, 1 skipped, 56 deselected`: the split-only `test_sqs_drain_after_site_switch` skipped because `E2E_ARM` defaulted to `mvp` (`tests/e2e/conftest.py:59`, `tests/e2e/helpers.py:65`). The stack was torn down with `docker compose --project-directory deploy/compose --profile '*' down` (exit 0).
- Rerun after the lead ruling: `git diff d99918f..854067e` still touched no app code under `apps/`, `tools/`, or `libs/`. Retagged the same images to `0.1.0-854067e`. `make up-split APPS=1` exited 0.
- Ran `E2E_ARM=split ~/.cache/jammy-tools/uv run --package jammy-e2e pytest tests/e2e -k "fence or sqs" -v`. Result: `2 passed, 56 deselected in 17.52s`; both `test_lease_fence_blocks_writes_without_lease` and `test_sqs_drain_after_site_switch` passed. The stack was torn down immediately with `docker compose --project-directory deploy/compose --profile '*' down` (exit 0).

No dispatcher or instruction-api code changed in Step 2. The initial skip and the approved rerun are both retained in the raw log.

## Fresh-stack failure diagnosis (2026-12-06 KST)

Three immediate fresh-stack reruns reproduced the timeout at `tests/e2e/test_faults.py:539`; the first and monitored reruns failed after about 31 seconds with `test_lease_fence_blocks_writes_without_lease` passing. The first failure and monitored failure are in `raw/r-step-2-baseline-immediate.log` and `raw/r-step-2-epoch-monitor-pytest.log`; `raw/r-step-2-epoch-monitor.txt` samples PostgreSQL and DynamoDB every 0.5 seconds during the latter.

The monitored run identifies a dispatcher epoch mismatch across Compose restarts. PostgreSQL retains `jammy.site_lease_state` in the named `pg-primary` volume (`deploy/compose/docker-compose.yml:68`), while `dynamodb-local` starts with `-inMemory` and resets its lease item (`deploy/compose/docker-compose.yml:131`). Before the monitored test, the PostgreSQL row was `jammy-a, holder=true, epoch=3, fenced=false`, but the new DynamoDB item was `holder=jammy-a, epoch=1` (`raw/r-step-2-epoch-up-snapshot.txt`). The test then changed the DynamoDB item to `e2e-site-b, epoch=2`; for the full 30-second poll, the database row remained `holder=true, epoch=3, fenced=false`. The dispatcher upsert only accepts an existing row when its epoch is less than or equal to the published epoch (`apps/dispatcher/internal/dispatch/fence.go:123-135`), so publication at the reset epoch cannot replace or fence the retained row. The test's `finally` restores the local holder and advances DynamoDB to epoch 3, after which the sampled row updates again; this matches the final state in `raw/r-step-2-epoch-final-site-lease-state.txt` and `raw/r-step-2-epoch-final-dynamodb-item.json`.

The 15-second lease TTL and 5-second renewal interval are configured in `deploy/compose/docker-compose.yml:34,47`; they do not resolve the stale database epoch because the local dispatcher does not publish a lower epoch. Dispatcher and instruction-api container logs were empty in the captured windows (`raw/r-step-2-baseline-dispatcher-1.log`, `raw/r-step-2-baseline-dispatcher-2.log`, `raw/r-step-2-baseline-instruction-api.log`, and the corresponding `raw/r-step-2-epoch-*.log` files).

## Lead ruling and Compose fix

The lead ruled that the dispatcher’s monotonic epoch guard is correct for real DynamoDB, where epochs do not reset. The local Compose defect is the mismatch between the persistent PostgreSQL volume and in-memory DynamoDB. No dispatcher or test code was changed.

`dynamodb-local` now runs with `-sharedDb -dbPath /home/dynamodblocal/data` backed by the named `dynamodb-local` volume. The pinned image runs as UID 1000, but a newly mounted volume starts root-owned; the Compose one-shot `dynamodb-local-data-init` service changes the data directory owner to UID/GID 1000 before the database starts. The actual container passed a write-access check and created `shared-local-instance.db` (`raw/r-step-2-volume-permissions.txt`). `deploy/compose/aws/init_aws.py` was left unchanged; its table create path remains idempotent, and `make up-split APPS=1` reported the table active on both the initial start and after the restart (`raw/r-step-2-up-run3-bootstrap-summary.log`).

Compose fix commit: `d2538b6`. Verification used the existing `0.1.0-d99918f` application image tags with `TAG=0.1.0-d99918f`; no image retag was needed.

The existing local PostgreSQL row was already at epoch 3 when the new named DynamoDB volume was first created. To preserve that local data and establish a matching baseline, the new DynamoDB volume was initialized once with the same holder and epoch before app containers started; this was a local environment migration, not a test change. Subsequent Compose restarts persisted both stores without removing volumes.

Five consecutive runs of `E2E_ARM=split ~/.cache/jammy-tools/uv run --package jammy-e2e pytest tests/e2e -k "fence or sqs" -v` passed, each with `2 passed, 56 deselected`: immediate after `make up-split APPS=1` (14.70s), same stack (15.42s), immediate after `make down` followed by `make up-split APPS=1` without volume removal (14.44s), then twice on that stack (15.03s and 14.02s). Run outputs are `raw/r-step-2-run1-immediate.log` through `raw/r-step-2-run5.log`; startup outputs for the two immediate runs are `raw/r-step-2-up-run1.log` and `raw/r-step-2-up-run3-after-down-up.log`. No readiness wait was needed in these runs. The final DynamoDB item and PostgreSQL row both had holder `jammy-a`, epoch 13, and the SQL row was unfenced (`raw/r-step-2-final-dynamodb-item.json`, `raw/r-step-2-final-site-lease-state.txt`).

## Follow-up: duplicate body race

The checker run recorded in `ctx_f9beb675f327` exposed a second, intermittent cause of the SQS queue-empty timeout. The test rebuilt the duplicate with `_instruction_body()` on the second pass; because `valid_from` and `valid_until` are stamped at second precision, calls crossing a second boundary produced different message bodies. The dispatcher treated the duplicate as conflicting and retained it for redrive, so run 1 timed out waiting for an empty queue even though fencing passed and all five rows were present; checker runs 2 and 3 passed.

The test now builds each instruction body once and reuses the first body's bytes for the duplicate. Fix commit: `82eff08d01435ed4c37e00373c65587745427979`. Stack verification is deferred to Task 7 Part R Step 4.

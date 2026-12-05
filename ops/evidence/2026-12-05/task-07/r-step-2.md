# Task 7 Part R Step 2 — e2e run

- Date: 2026-12-05
- Image base commit: `d99918fd159b5e3df92661b816f4e9d1a539703b`
- Raw log: `ops/evidence/2026-12-05/task-07/raw/r-step-2.log`

## Commands and result

- First run: `git diff d99918f..03d1278` changed only Step 1 evidence and `tests/e2e/test_faults.py`; it touched no app code under `apps/`, `tools/`, or `libs/`. Reused the images from `d99918f` by retagging them to `0.1.0-03d1278`. `make up-split APPS=1` exited 0. The approved pytest command without an arm override reported `1 passed, 1 skipped, 56 deselected`: the split-only `test_sqs_drain_after_site_switch` skipped because `E2E_ARM` defaulted to `mvp` (`tests/e2e/conftest.py:59`, `tests/e2e/helpers.py:65`). The stack was torn down with `docker compose --project-directory deploy/compose --profile '*' down` (exit 0).
- Rerun after the lead ruling: `git diff d99918f..854067e` still touched no app code under `apps/`, `tools/`, or `libs/`. Retagged the same images to `0.1.0-854067e`. `make up-split APPS=1` exited 0.
- Ran `E2E_ARM=split ~/.cache/jammy-tools/uv run --package jammy-e2e pytest tests/e2e -k "fence or sqs" -v`. Result: `2 passed, 56 deselected in 17.52s`; both `test_lease_fence_blocks_writes_without_lease` and `test_sqs_drain_after_site_switch` passed. The stack was torn down immediately with `docker compose --project-directory deploy/compose --profile '*' down` (exit 0).

No dispatcher or instruction-api code changed in Step 2. The initial skip and the approved rerun are both retained in the raw log.

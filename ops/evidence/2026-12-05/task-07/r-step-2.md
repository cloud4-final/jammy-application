# Task 7 Part R Step 2 — e2e run

- Date: 2026-12-05
- Stack image tag: `0.1.0-03d1278`
- Image base commit: `d99918fd159b5e3df92661b816f4e9d1a539703b`
- Step 1 code/evidence head before this step: `03d12784d19bf75497e7c07bf86ce221f5540567`
- Raw log: `ops/evidence/2026-12-05/task-07/raw/r-step-2.log`

## Commands and result

- Compared `d99918f..HEAD`: changed paths were `ops/evidence/2026-12-05/task-07/r-step-1.md`, `ops/evidence/2026-12-05/task-07/raw/r-step-1.log`, and `tests/e2e/test_faults.py`. `git diff d99918f..HEAD` touched no app code under `apps/`, `tools/`, or `libs/`, so the local images from `d99918f` were retagged to `0.1.0-03d1278`.
- `make up-split APPS=1` exited 0 and Compose showed the split services up with tag `0.1.0-03d1278`.
- Ran the lead-approved command: `~/.cache/jammy-tools/uv run --package jammy-e2e pytest tests/e2e -k "fence or sqs" -v`. Result: `1 passed, 1 skipped, 56 deselected`; pytest exited 0. `test_lease_fence_blocks_writes_without_lease` passed; `test_sqs_drain_after_site_switch` was skipped. The split-only fixture at `tests/e2e/conftest.py:59` skips when `E2E_ARM` is not `split`; `E2EConfig.from_env()` defaults the arm to `mvp` when `E2E_ARM` and `ARM` are unset (`tests/e2e/helpers.py:65`).
- The stack was torn down immediately with `docker compose --project-directory deploy/compose --profile '*' down` (exit 0). No code was changed in Step 2.

The result differs from the expected two passing tests. I am asking whether to rerun with `E2E_ARM=split`; no further test run is started pending the ruling.

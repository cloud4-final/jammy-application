# Task 7 Part R Step 4 — final verification

- Date: 2026-12-06
- Branch: `YangJunMan/t07-ha`
- HEAD before evidence commit: `e36e50309e3738f705c772accbc0f6d05b3b8b11`
- Image tag: `0.1.0-e36e503`
- Image platform: `linux/arm64`

## Image setup

The first `make up-split APPS=1` attempt exited 2 because GHCR did not have `plantsim:0.1.0-e36e503`; Compose interrupted the other app pulls. The Compose file locally builds only `migrate`, so I built the seven app images from this HEAD with their repository Dockerfiles, including `tools/plantsim/Dockerfile`, and tagged them `0.1.0-e36e503`. The next `make up-split APPS=1` exited 0 and reported all split services ready.

## E2E and lint

- Run 1: `E2E_ARM=split ~/.cache/jammy-tools/uv run --package jammy-e2e pytest tests/e2e -k "fence or sqs" -v` — `2 passed, 56 deselected`; both `test_lease_fence_blocks_writes_without_lease` and `test_sqs_drain_after_site_switch` passed.
- Restart: `make down` exited 0 without removing named volumes; `make up-split APPS=1` exited 0 and reported all split services ready.
- Run 2 after restart: same E2E command — `2 passed, 56 deselected`; both required tests passed again.
- Ruff: `~/.cache/jammy-tools/uv run ruff check tests/e2e` — `All checks passed!`.
- Final teardown: `make down` exited 0; `docker compose --project-directory deploy/compose --profile '*' ps -a` returned only its header, with no containers.

## Tool versions

- Go `go1.27.4 darwin/arm64`
- Python `3.14.10`; pytest `9.1.1`
- uv `0.12.24`; Ruff `0.16.10`
- Docker client/server `28.3.0`; Compose `2.38.1-desktop.1`; Buildx `0.25.0-desktop.1`

No application code was changed. The raw command log contains no secrets or IP addresses; SHA-256: `494be478f5e8ee2de772263c4b30de7653e6463a8cbd7c674f806aa9766abd65` (`ops/evidence/2026-12-05/task-07/raw/r-step-4.log`).

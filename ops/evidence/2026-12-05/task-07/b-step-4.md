# Task 7 Part B Step 4

## Commands run

- Set the approved native toolchain paths and recorded `go version`, `golangci-lint version`, `helm version --short`, `helm plugin list`, `uv --version`, `kubeconform -v`, and `docker info --format '{{.ServerVersion}}'`.
- `go test -race -count=1 -v ./apps/migrate/`
- `golangci-lint run ./apps/migrate/...`
- `docker build -q -f apps/migrate/Dockerfile -t jammy-migrate:t07 .`
- Created the temporary `t07-migrate` Docker network and a `postgres:17.12-trixie` container; polled `pg_isready`; ran the migration image with a throw-away multi-host DSN whose first host was `db-down`; removed the temporary container and network.
- `go test -race -count=1 ./...`
- After the full suite failed in `apps/archiver-go`, ran the coordinator-directed single retry: `go test -race -count=1 ./apps/archiver-go/...`.
- Remaining regression checks run so far: `golangci-lint run ./...`, `gofmt -l libs apps tools`, and `uv run pytest apps/operator-dashboard`.
- `uv run --package operator-dashboard pytest apps/operator-dashboard -q`
- `uv run ruff --version`; `uv run ruff check apps/operator-dashboard tests/e2e`

## Output summary

The native toolchain matched the plan: Go 1.27.4, golangci-lint 2.14.0, Helm 4.3.2 with unittest 1.1.2, uv 0.12.24, kubeconform 0.6.7, and Docker 28.3.0. The focused migration suite passed all three tests, scoped lint reported `0 issues.`, and the image built with digest `sha256:8414e0573c9d7b1b096bce38b4057d9ded0ede39f4410e2945faaffc71239230`. The two-host migration run applied migrations 1 through 7 and exited 0; the temporary network and container were removed.

The initial full Go regression exited 1 with four failures in `apps/archiver-go`: `TestS3RowsEqualUniquePublished` reported `rows=10000 unique=10000`; `TestSealWrittenAfterWatermark` got `NoSuchKey`; `TestLateEventGoesToRawLate` reported the original seal changed or the event was not archived; and `TestKill9MidFlushNoLossNoExtraKeys` reported no Parquet write before SIGKILL. Per the coordinator's ruling, I treated that run as shared-host interference because Part B does not touch `apps/archiver-go`; the isolated package retry passed all six packages with exit 0. The subsequent full lint reported `0 issues.` and `gofmt -l` returned no files.

`uv run pytest apps/operator-dashboard` failed during collection in the cache-backed environment set with `UV_PROJECT_ENVIRONMENT=$HOME/.cache/jammy-tools/t07-part-b-step4-venv`: 0 items were collected and four test modules failed with `ModuleNotFoundError: No module named 'operator_dashboard'`. The lead approved `uv run --package operator-dashboard pytest apps/operator-dashboard -q` instead; it passed 52 tests, which is correct for this branch (Part C adds the 53rd).

A first Ruff run used the shorter PATH from the resume brief, which resolves to uv 0.12.12; `uv run` refused with ``Required uv version `>=0.12.24, <0.13` does not match`` (exit 2). With the §6.0 toolchain (uv 0.12.24, ruff 0.16.10, Helm 4.3.2, kubeconform 0.6.7), `uv run ruff check apps/operator-dashboard tests/e2e` reported `All checks passed!` (exit 0). `make helm-test` applies to Part H and later, so it was not run. Code commit under verification: `3625908c2d4757aa7299961da73e8c892969201b`.

## Raw log

`ops/evidence/2026-12-05/task-07/raw/b-step-4.log`

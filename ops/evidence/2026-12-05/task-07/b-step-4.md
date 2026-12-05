# Task 7 Part B Step 4

## Commands run

- Set the approved native toolchain paths and versions: `go version`, `golangci-lint version`, `helm version --short`, `helm plugin list`, `uv --version`, `kubeconform -v`, and `docker info --format '{{.ServerVersion}}'`.
- `go test -race -count=1 -v ./apps/migrate/`
- `golangci-lint run ./apps/migrate/...`
- `docker build -q -f apps/migrate/Dockerfile -t jammy-migrate:t07 .`
- Created the temporary `t07-migrate` Docker network and a `postgres:17.12-trixie` container; polled `pg_isready`; ran the migration image with a throw-away multi-host DSN whose first host was `db-down`; removed the temporary container and network.
- `go test -race -count=1 ./...`

## Output summary

The native toolchain matched the plan: Go 1.27.4, golangci-lint 2.14.0, Helm 4.3.2 with unittest 1.1.2, uv 0.12.24, kubeconform 0.6.7, and Docker 28.3.0. The focused migration suite passed all three tests, lint reported `0 issues.`, and the image built with digest `sha256:8414e0573c9d7b1b096bce38b4057d9ded0ede39f4410e2945faaffc71239230`. The two-host migration run applied migrations 1 through 7 and exited 0; the temporary network and container were removed.

The full Go regression exited with failure in `apps/archiver-go`: `TestS3RowsEqualUniquePublished` reported `rows=10000 unique=10000`; `TestSealWrittenAfterWatermark` got `NoSuchKey`; `TestLateEventGoesToRawLate` reported the original seal changed or the event was not archived; and `TestKill9MidFlushNoLossNoExtraKeys` reported no Parquet write before SIGKILL. Other packages shown in the output passed. Because this differed from the plan's expected clean regression, I stopped before running the remaining full-regression commands and asked the coordinator for direction. No cause is inferred. Code commit under verification: `3625908c2d4757aa7299961da73e8c892969201b`.

## Raw log

`ops/evidence/2026-12-05/task-07/raw/b-step-4.log`

# Task 7 Part C Step 4

- Commands run: configured and checked the approved native toolchain; ran the first full-regression command, `go test -race -count=1 ./...`.
- Output summary: toolchain versions matched the plan. The Go suite exited 1 rather than the planned success: `apps/instruction-api/internal/api` failed `TestLeaseEpochPersistedAndStaleRejected` (`site without lease row got 503`), and `apps/processor-go` failed `TestFencedProcessorWaitsToPullAndRecovers` (timed out waiting for PostgreSQL). Stopped at the first discrepancy and have not run golangci-lint, gofmt, the package-scoped dashboard pytest suite, Ruff, or Helm tests. Awaiting lead direction before continuing Step 4.
- Raw log: `ops/evidence/2026-12-05/task-07/raw/c-step-4.log`
- Code commit: `4b6517493ef3f4005ff6cbcb5055c320bee9750a` (`fix(dashboard): reconnect across primary promotion`)

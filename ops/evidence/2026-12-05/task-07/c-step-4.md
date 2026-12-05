# Task 7 Part C Step 4

- Commands run: configured and checked the approved native toolchain; ran `go test -race -count=1 ./...`; following lead direction, reran `go test -race -count=1 -run '^TestLeaseEpochPersistedAndStaleRejected$' ./apps/instruction-api/internal/api` and `go test -race -count=1 ./apps/processor-go/` separately; then ran `golangci-lint run ./...`, `gofmt -l libs apps tools`, `uv run --package operator-dashboard pytest apps/operator-dashboard -q`, and `uv run ruff check apps/operator-dashboard tests/e2e`.
- Output summary: the full Go suite initially exited 1 under parallel Docker load: `TestLeaseEpochPersistedAndStaleRejected` reported `site without lease row got 503`, and `TestFencedProcessorWaitsToPullAndRecovers` timed out waiting for PostgreSQL. Both isolated reruns passed. `golangci-lint` reported 0 issues, `gofmt` printed no paths, the package-scoped dashboard suite passed (53 passed in 105.99s), and Ruff reported all checks passed. The plan's root pytest form was `uv run pytest apps/operator-dashboard -q`; the executed package-scoped form follows the lead's instruction and README. The broader Ruff command covers the Part C dashboard lint target. Helm tests are scheduled for Part H and later.
- Raw log: `ops/evidence/2026-12-05/task-07/raw/c-step-4.log`
- Code commit: `4b6517493ef3f4005ff6cbcb5055c320bee9750a` (`fix(dashboard): reconnect across primary promotion`)

## Follow-up reruns (2026-12-05)

- Tool versions: Go `go1.27.4 darwin/arm64`; golangci-lint `2.14.0`; Helm `v4.3.2+g8346aaa`; uv `0.12.24`; kubeconform `v0.6.7`.
- `uv run --package operator-dashboard pytest apps/operator-dashboard -q -k test_plant_reasons_and_windows`: passed, 1 passed and 52 deselected (12.09s).
- `go test -race -count=1 -run '^TestLargeRejectedBatchCompletesQuickly$' ./apps/ingest-go/internal/server/.`: passed (3.594s).
- `uv run --package operator-dashboard pytest apps/operator-dashboard -q`: passed, 53 passed (43.92s).
- Raw outputs are appended to `ops/evidence/2026-12-05/task-07/raw/c-step-4.log`. No code files were changed.

# Task 3 Integration Evidence

Date: 2026-12-05
Branch: `YangJunMan/t03-idempotency`
Base at branch creation: `origin/ha-dr/integration` (`6cc7ab9ee195e76e253a29199b6303268113a783`)

## Merges

The three part branches merged without conflicts in the requested A → B → C order:

| Part | Merge commit | Message |
|---|---|---|
| A | `076596202b4084f5f095b59776f29876c460e9cb` | `merge(t03): part A ingest 503 wording` |
| B | `b034033ca3a3f03eaed71f3335f79dca674b2c28` | `merge(t03): part B processor resend test` |
| C | `01cf87115c5e811b8fb84b2ff4a2fca52832fe74` | `fix(ingest,instruction-api): make retries idempotent across commit-then-fail` |

The Part C merge commit includes the required `Co-Authored-By` trailer. The shared `origin/ha-dr/integration` tracking ref later advanced to `0124759b031bab1284044fc351f2a1a6e88a7cba`, two commits beyond the base used to create this branch. No additional base merge was made; the branch follows the requested base and part merge sequence, and the PR targets the current `ha-dr/integration` branch.

## Commands and results

| Command | Result | Raw log |
|---|---|---|
| `git fetch origin` | PASS, exit 0 | No output |
| `go build ./...` | PASS, silent, exit 0 | `ops/evidence/2026-12-05/task-03/logs/integration-build.log` |
| `go test -race -count=1 ./apps/ingest-go/... ./apps/processor-go/... ./apps/instruction-api/...` | PASS, 14 packages `ok`, 1 package with no test files, exit 0 | `ops/evidence/2026-12-05/task-03/logs/integration-focused-tests.log` |
| `go test -race -count=1 ./...` | PASS, 51 packages `ok`, 7 packages with no test files, exit 0 | `ops/evidence/2026-12-05/task-03/logs/integration-all-tests.log` |
| `golangci-lint run ./...` | PASS, `0 issues.`, exit 0 | `ops/evidence/2026-12-05/task-03/logs/integration-golangci-lint.log` |
| `make migrations-check` | PASS; migrations 0001–0008 applied, rolled down, and applied again; exit 0 | `ops/evidence/2026-12-05/task-03/logs/integration-migrations-check.log` |
| `make contracts-check` | PASS; proto checks, migrations check, OpenAPI lint and bundle completed, exit 0 | `ops/evidence/2026-12-05/task-03/logs/integration-contracts-check.log` |

Redocly reported two `info.license` warnings for the existing OpenAPI documents; it reported no errors, and the command exited 0.

## Live state changed

None. No live site or deployment was changed.

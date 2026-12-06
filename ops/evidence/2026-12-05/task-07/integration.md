# Task 7 integration regression

## Merged heads and code commits

- Task branch before integration merge: `08b5d444a5c8d113a63c2c694b0d45b8c36ecbfd` (`YangJunMan/t07-ha`).
- Fetched `origin/ha-dr/integration` at `9a271842b55a0c13a81aa610456473538ef7c750` (the approved Task 4/5/6 integration head).
- Clean no-ff merge commit: `f9819d334e217dd30c436db1ffe8f2eaddcde80a`; no conflicts.
- Part H Step 1 test code: `bcc08dbdf67a783e0e068a773ef4186ed06bb59c`.
- Part H Step 3 chart implementation: `fcd20bd1a7f1ba9b53f0994d915e6602802679e6`.
- Coordinator-directed site-A spread and test: `0986ae0e51259d4aaad2fe24f2e1832ed89f4585`.
- Code head before this evidence commit: `0986ae0e51259d4aaad2fe24f2e1832ed89f4585`.

Part H Step 2 produced the expected red result: 7 failed, 106 passed, 113 total. Step 4 passed with 113 tests before the extra site-A spread test; the coordinator-directed follow-up raised the final Helm test count to 114, all passing. Detailed Part H results are in `h-step-1.md` through `h-step-4.md` and their raw logs.

## Regression results

| Command | Result | Raw log |
|---|---|---|
| `go test -race -count=1 ./...` | First run exited 1 only at `apps/portal-publisher:TestOnlyLeaderPublishes` (`main_test.go:200`, follower led and wrote `latest.json` once); other packages passed. Per the coordinator ruling, this is a race-load flake from the 1 s lease / 500 ms renew deadline. The isolated rerun passed; the full suite was not rerun. | `raw/integration-go-test.log` |
| `go test -race -count=1 -run TestOnlyLeaderPublishes ./apps/portal-publisher/` | Passed (`ok`, 4.839 s). | `raw/integration-go-test-onlyleader.log` |
| `golangci-lint run ./...` | Passed, 0 issues. | `raw/integration-golangci-lint.log` |
| `gofmt -l` on the 15 Go files changed from `origin/ha-dr/integration..HEAD` | No output. | `raw/integration-gofmt.log` |
| `uv run --package operator-dashboard pytest apps/operator-dashboard -q` | 53 passed. | `raw/integration-dashboard-pytest.log` |
| `uv run ruff check apps/operator-dashboard tests/e2e` | All checks passed. | `raw/integration-ruff.log` |
| `make helm-test` before the site-A spread follow-up | 113 passed; mvp/split chart lint passed; kubeconform valid counts were 26/29 with zero invalid resources or errors. | `raw/integration-helm-test.log` |
| `make migrations-check` | Passed, exit 0. | `raw/integration-migrations-check.log` |
| `make contracts-check` | Passed, exit 0. Redocly reported two non-fatal missing `info.license` warnings. | `raw/integration-contracts-check.log` |
| Final `make helm-test` after the site-A spread follow-up | 114 passed; chart lint passed twice; kubeconform mvp `Valid: 26`, split `Valid: 29`, with zero invalid resources or errors. | `raw/integration-post-spread-helm-test.log` |
| `helm template ... | grep -c '^kind: Role$'` | Printed `2`. | `raw/integration-post-spread-role-count.log` |

No compose stack was started. The raw version capture is `raw/integration-versions.log`; it contains no secrets or internal IP addresses.

## Tool versions

- Go: `go1.27.4 darwin/arm64`
- golangci-lint: `2.14.0`
- Helm: `v4.3.2+g8346aaa`
- Helm unittest plugin: `1.1.2`
- uv: `0.12.24`
- kubeconform: `v0.6.7`
- Docker server: `28.3.0`

# Task 6 integration evidence

Date: 2026-12-05

## Integration

- Branch: `YangJunMan/t06-nats`
- Base: `origin/ha-dr/integration` at `7ac64ee389de398df6932de0945581c02a95c203`
- Part A merge: `1773071c4ded621e5fc6c7c757287733228c0e09` — `merge(t06): part A natsx reconnect`
- Part B merge: `23da2376e130612eb32fb844b22c8ab04b82dd64` — `fix(ingest): absorb NATS leader elections and reconnects`
- Both merges completed without conflicts and include the required `Co-Authored-By` trailer.
- Part A reconnects with a 250 ms wait and jitter while preserving ordered server URLs. Part B retries raw publishes within `PUBLISH_RETRY_TOTAL=3s` and scopes readiness to the raw stream.

## Regression results

| Command | Result | Log |
|---|---|---|
| `go build ./...` | PASS; silent, exit 0 | `logs/integration-go-build.log` |
| `go test -race ./libs/go/natsx/... ./apps/ingest-go/...` | PASS; all packages passed | `logs/integration-targeted-race.log` |
| `go test -race -count=1 ./...` | PASS; 51 packages passed, 7 packages had no test files, exit 0 | `logs/integration-full-race.log` |
| `golangci-lint run ./...` | PASS; `0 issues.` | `logs/integration-golangci-lint.log` |
| `gofmt -l apps/ingest-go libs/go/natsx` | PASS; no files listed | `logs/integration-gofmt.log` |
| `HELM_PLUGINS=$HOME/.cache/jammy-tools/plugins make helm-test` | PASS; 17 suites and 103 tests passed; both values lint and template validations passed | `logs/integration-helm-test.log` |
| `make contracts-check` | PASS; protobuf, migrations, OpenAPI validation, and bundle check completed | `logs/integration-contracts-check.log` |
| `grep -rn 'func TestReconnectWaitIs250ms' libs/go/natsx/` | PASS; exactly one match at `natsx_test.go:110` | `logs/integration-plan-grep.log` |

The Helm chart lint printed an icon recommendation. OpenAPI lint printed two missing-license warnings, one for each API description; validation and the target still exited successfully. `contracts-check` used its direct Docker commands; no Compose stack was started. No Docker startup timeout or test failure occurred.

## Tool versions

See `logs/integration-versions.log`: Go 1.27.4, golangci-lint 2.14.0, Helm 4.3.2, Helm unittest 1.1.2, GNU Make 3.81, Buf 1.68.4, Docker 28.3.0, Git 2.54.0, GitHub CLI 2.98.0, and jq 1.7.1.

## Open issue D10

An election that lasts longer than the default `PUBLISH_RETRY_TOTAL=3s` exceeds the in-request retry budget and returns HTTP 503 with `Retry-After: 2`. Task 10 measures this case.

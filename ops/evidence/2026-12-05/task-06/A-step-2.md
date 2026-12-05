## Commands

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
go test -race ./libs/go/natsx/ -run '^TestReconnectWaitIs250ms$' -count=1 >ops/evidence/2026-12-05/task-06/logs/A-step-2-1.log 2>&1; echo "exit=$?" | tee -a ops/evidence/2026-12-05/task-06/logs/A-step-2-1.log
```

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
go test -race ./libs/go/natsx/... ./apps/ingest-go/... >ops/evidence/2026-12-05/task-06/logs/A-step-2-2.log 2>&1; echo "exit=$?" | tee -a ops/evidence/2026-12-05/task-06/logs/A-step-2-2.log
```

## Output summary

- Command 1: `--- FAIL: TestReconnectWaitIs250ms`; `natsx_test.go:120: ReconnectWait = 1s, want 250ms`; `FAIL github.com/cloud4-final/jammy-application/libs/go/natsx`; `FAIL`; `exit=1`.
- Command 2: `--- FAIL: TestReconnectWaitIs250ms`; `natsx_test.go:120: ReconnectWait = 1s, want 250ms`; `FAIL github.com/cloud4-final/jammy-application/libs/go/natsx`; `ok github.com/cloud4-final/jammy-application/apps/ingest-go 5.851s`; `ok github.com/cloud4-final/jammy-application/apps/ingest-go/internal/server 178.641s`; `? github.com/cloud4-final/jammy-application/apps/ingest-go/internal/sinkdb [no test files]`; `ok github.com/cloud4-final/jammy-application/apps/ingest-go/internal/sinkjs 1.826s`; `FAIL`; `exit=1`.
- Both failures match the planned RED result; no ingest package failed.

## Raw logs

- `ops/evidence/2026-12-05/task-06/logs/A-step-2-1.log`
- `ops/evidence/2026-12-05/task-06/logs/A-step-2-2.log`

## Commit

`910e192`

## Live state changed

none

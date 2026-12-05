## Commands

- `mkdir -p ops/evidence/2026-12-05/task-03/logs`
- `export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && go version`
- `export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && golangci-lint version`
- `docker info`
- `git merge-base --is-ancestor 0078dd3 HEAD`
- `gofmt -l apps/instruction-api/internal/api/api_test.go`

## Output summary

- PASS: `go version go1.27.4 darwin/arm64`; exit=0.
- PASS: `golangci-lint` version v2.14.0; exit=0.
- PASS: `docker info` exit=0; daemon details were not copied into the log.
- PASS: merge-base check exit=0; HEAD contains 0078dd3.
- PASS: `gofmt -l` printed no paths; exit=0.

## Raw logs

- `ops/evidence/2026-12-05/task-03/logs/C-step-1-1.log`
- `ops/evidence/2026-12-05/task-03/logs/C-step-1-2.log`
- `ops/evidence/2026-12-05/task-03/logs/C-step-1-3.log`
- `ops/evidence/2026-12-05/task-03/logs/C-step-1-4.log`
- `ops/evidence/2026-12-05/task-03/logs/C-step-1-5.log`

## Commit

`49231d6`

## Live state changed

none

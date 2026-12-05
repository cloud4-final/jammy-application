## Commands

- `gofmt -l apps/ingest-go/internal/server/`
- `go test -race ./apps/ingest-go/internal/server/ -run '^TestIngestReturns503WhenAckUnknown$' -count=1`

## Output summary

- PASS: `gofmt -l` printed no paths; `exit=0`.
- PASS: `ok github.com/cloud4-final/jammy-application/apps/ingest-go/internal/server 2.909s`; `exit=0`.

## Raw logs

- `ops/evidence/2026-12-05/task-03/logs/A-step-3-1.log`
- `ops/evidence/2026-12-05/task-03/logs/A-step-3-2.log`

## Commit

`076b5e6`

## Live state changed

none

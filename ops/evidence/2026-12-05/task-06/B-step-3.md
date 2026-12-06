## Commands

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
gofmt -l apps/ingest-go/
go build ./apps/ingest-go/...
go test -race ./apps/ingest-go/internal/server/ -run '^(TestPublishRetriesDuringLeaderElection|TestReadyzIgnoresQuarantineStream|TestIngestReturns503WhenAckUnknown)$' -count=1 -v
```

## Output summary

- `gofmt -l apps/ingest-go/`: no output; exit=0.
- `go build ./apps/ingest-go/...`: no output; exit=0.
- Targeted server tests: `--- PASS: TestPublishRetriesDuringLeaderElection`, `--- PASS: TestReadyzIgnoresQuarantineStream`, `--- PASS: TestIngestReturns503WhenAckUnknown`; `ok github.com/cloud4-final/jammy-application/apps/ingest-go/internal/server`; exit=0.
- 0 issues.

## Raw logs

- `ops/evidence/2026-12-05/task-06/logs/B-step-3-1.log`
- `ops/evidence/2026-12-05/task-06/logs/B-step-3-2.log`
- `ops/evidence/2026-12-05/task-06/logs/B-step-3-3.log`

## Commit

`03009ff`

## Live state changed

none

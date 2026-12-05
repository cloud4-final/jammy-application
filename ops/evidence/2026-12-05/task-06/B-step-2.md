## Commands

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
go test -race ./apps/ingest-go/internal/server/ -run '^(TestPublishRetriesDuringLeaderElection|TestReadyzIgnoresQuarantineStream)$' -count=1
go test -race ./libs/go/natsx/... ./apps/ingest-go/...
```

## Output summary

- Focused server tests: `--- FAIL: TestPublishRetriesDuringLeaderElection` (got HTTP 503) and `--- FAIL: TestReadyzIgnoresQuarantineStream` (`/readyz = 503`); exit=1.
- Broader tests: `ok` for `libs/go/natsx` and `apps/ingest-go/internal/sinkjs`; `--- FAIL: TestRejectInvalidParityEnv/PUBLISH_RETRY_TOTAL` (accepted `0s`), `--- FAIL: TestPublishRetriesDuringLeaderElection`, and `--- FAIL: TestReadyzIgnoresQuarantineStream`; exit=1.
- These are exactly the expected Part B failures from §3.4; 0 issues outside those expected failures.

## Raw logs

- `ops/evidence/2026-12-05/task-06/logs/B-step-2-1.log`
- `ops/evidence/2026-12-05/task-06/logs/B-step-2-2.log`

## Commit

`5b33b7f`

## Live state changed

none

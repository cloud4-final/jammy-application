## Commands

- `go test -race ./apps/ingest-go/internal/server/ -run '^TestIngestReturns503WhenAckUnknown$' -count=1`
- `go test -race ./apps/ingest-go/... ./apps/processor-go/... ./apps/instruction-api/...`
- `go test -race -count=1 -run '^TestFencedProcessorWaitsToPullAndRecovers$' ./apps/processor-go/`
- `go test -race -count=1 -run '^TestSubmitQueryTimeout$' ./apps/instruction-api/...`

## Output summary

- FAIL (expected): focused `TestIngestReturns503WhenAckUnknown` got the existing detail `Storage cannot accept the batch`; `exit=1`.
- FAIL (broad run): the target ingest test failed as expected, with a `maximum bytes exceeded` warning; processor `TestFencedProcessorWaitsToPullAndRecovers` reported summary count 0, want 3; instruction API `TestSubmitQueryTimeout` timed out after 6.71s; `exit=1`.
- PASS: isolated processor rerun returned `ok` in 24.165s; `exit=0`.
- PASS: isolated instruction API rerun returned `ok`; `exit=0`.

## Raw logs

- `ops/evidence/2026-12-05/task-03/logs/A-step-2-1.log`
- `ops/evidence/2026-12-05/task-03/logs/A-step-2-2.log`
- `ops/evidence/2026-12-05/task-03/logs/A-step-2-3.log`
- `ops/evidence/2026-12-05/task-03/logs/A-step-2-4.log`

## Commit

`21b9983`

## Live state changed

none

## Commands

- `go test -race ./apps/instruction-api/internal/api/ -run '^TestInstructionRetry(AfterCommit|AcrossSites)ReturnsSameID$' -count=1`
- `go test -race ./apps/ingest-go/... ./apps/processor-go/... ./apps/instruction-api/...`

The required jammy-tools PATH was exported before each Go command; output and exit status were written to the corresponding raw log.

## Output summary

- PASS: the focused command failed only `TestInstructionRetryAfterCommitReturnsSameID` and `TestInstructionRetryAcrossSitesReturnsSameID`, as expected; both retries returned 202 with the newly supplied instruction ID instead of 200 with the first ID. exit=1.
- PASS: the wider command passed all ingest, processor, and other instruction-api packages; only `apps/instruction-api/internal/api` failed on those same two expected tests. exit=1.
- An initial focused-test logging wrapper hit zsh's read-only `status` variable after the test completed. The focused command was rerun with `rc`, and the captured rerun log contains the expected output and exit code.

## Raw logs

- `ops/evidence/2026-12-05/task-03/logs/C-step-2-1.log`
- `ops/evidence/2026-12-05/task-03/logs/C-step-2-2.log`

## Commit

`93b2f74`

## Live state changed

none

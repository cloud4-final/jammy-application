# Task 4 ruling fix evidence

Base: `YangJunMan/t04-archiver` at `5a792fd` in worktree `t04-integ`.
Code commit: `5fff7958b71cde5aecbab246a30c35ee299ea972` (`fix(archiver): retry S3 auth and missing-bucket errors`).

## Red

- `go test -count=1 -run TestPermanentFlushErrorClassification ./apps/archiver-go/internal/sourcejs/` exited 1. It reported `401 unauthorized`, `403 access denied`, `404 no such bucket`, and `wrapped 403` as permanent when each expected false.
- After adding the remaining tests and the new callback arguments, `go test -count=1 -run TestRetryReason ./apps/archiver-go/internal/sourcejs/` exited 1 at compile time with `too many arguments in call to Run`, before the new API was implemented. The output also included undefined `reasonAuth` identifiers in the new tests before the constants were added.

## Green

- Focused tests: `go test -count=1 -run 'Test(PermanentFlushErrorClassification|RetryReason|RunNaksAfterFlushAttempts|PermanentUploadErrorTerminates)$' ./apps/archiver-go/internal/sourcejs/` passed (`ok`, 3.592s).
- Verify: `go test -race -count=1 ./apps/archiver-go/...` passed; all six packages reported `ok`.
- Verify: `golangci-lint run ./apps/archiver-go/...` reported `0 issues.`
- Verify: `gofmt -l apps/archiver-go` produced no output.
- `git diff --check` produced no output.
- No Docker startup flake occurred. No live step was performed.

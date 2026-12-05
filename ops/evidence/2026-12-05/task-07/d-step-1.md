# Task 7 Part D Step 1

- Commands: reset the clean worktree to `0078dd3`; extract the Part D Step 1 diff block from `task-07.md` into `/tmp/t07-lease-step1.diff`; apply it with `git apply --index`; run `git diff --cached --check`; commit the test patch.
- Output: diff applied with no whitespace errors. It adds only `apps/dispatcher/internal/lease/dynamo_test.go` (115 lines).
- Test execution: not run in Step 1; the plan runs it in Step 2.
- Raw log: `ops/evidence/2026-12-05/task-07/raw/d-step-1.log`.
- Code commit: `e4a293e80a11d784c10123816b5e8a5372cb897f` (`test(dispatcher): require the lease table name on DynamoDB calls`).

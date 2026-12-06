# Task 7 Part D Step 3

- Commands: extract the Part D Step 3 diff block from `task-07.md` into `/tmp/t07-lease-step3.diff`; apply it with `git apply --index`; run `git diff --cached --check`; run `go test -race -count=1 -v -run 'TestNewTableSendsConfiguredTableName|TestLeaseAgainstDynamoDBLocal' ./apps/dispatcher/internal/lease/` with the requested native Go toolchain.
- Output: implementation diff applied cleanly and changed only `apps/dispatcher/internal/lease/dynamo.go`. Both tests passed; the DynamoDB Local case passed in 65.27 seconds, within its 180-second context timeout.
- Raw log: `ops/evidence/2026-12-05/task-07/raw/d-step-3.log`.
- Code commit: `253605670c0507f94fa0490aa22ab34ea7705469` (`fix(dispatcher): send LEASE_TABLE on every lease DynamoDB call`).

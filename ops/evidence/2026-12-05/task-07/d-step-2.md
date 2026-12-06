# Task 7 Part D Step 2

- Commands: export the requested native toolchain PATH and Go cache variables; check `go version` and Docker server version; run `go test -count=1 -run 'TestNewTableSendsConfiguredTableName|TestLeaseAgainstDynamoDBLocal' ./apps/dispatcher/internal/lease/`.
- Output: Go `1.27.4 darwin/arm64`; Docker server `28.3.0`; no `DISPATCHER_TEST_DYNAMODB` override, so the test started its own DynamoDB Local container. Both tests failed with `missing required field, GetItemInput.TableName.`, matching the expected pre-fix result.
- Raw log: `ops/evidence/2026-12-05/task-07/raw/d-step-2.log`.
- Test code commit: `e4a293e80a11d784c10123816b5e8a5372cb897f`.

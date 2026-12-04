# Task 5 Step 2 evidence

- Command run: `make helm-test 2>&1 | tee ops/evidence/2026-12-05/task-05/logs/step-2-helm-test.log`.
- Output summary: exit 2, matching the planned red run: 5 suites failed, 12 passed; 8 tests failed, 4 errored, 95 passed, 103 total. Failures were the planned missing site values, missing priority class fields/template, and missing tolerations.
- Raw log: `ops/evidence/2026-12-05/task-05/logs/step-2-helm-test.log`
- Step commit: `3b3a0f79296b7d812895dbcc333c6639a880e2ff` (`chore(evidence): task 5 step 2 expected helm-test failures`).
- Changed live state: none.

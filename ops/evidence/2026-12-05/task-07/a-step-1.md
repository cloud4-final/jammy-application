# Task 7 Part A Step 1

- Commands: extracted the Part A Step 1 diff from the plan; `git apply --index /tmp/t07-a-step-1.diff`; `git diff --cached --check`; `git diff --cached --stat`; committed the test patch.
- Output summary: patch applied cleanly; whitespace check passed; only `libs/go/dbx/dbx_test.go` changed (+157 lines). No tests were run in this step; the planned failing command is Step 2.
- Raw log: `ops/evidence/2026-12-05/task-07/raw/a-step-1.log`
- Code commit: `9187429f165b1a3545bba913ab7d640e1fa2bfd3`

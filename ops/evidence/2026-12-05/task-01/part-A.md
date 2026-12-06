# Task 1 Part A implementation evidence

- Worktree: `jammy-application/t01-baseline`
- Branch: `ha-dr/t01-baseline` tracking `origin/ha-dr/integration`
- Commit range from fetched integration: `0124759b031bab1284044fc351f2a1a6e88a7cba..e31bed37565091725c4e4c40fdbc421bab581dca`
- Implementation commit: `e31bed37565091725c4e4c40fdbc421bab581dca`
- Commit message: `feat(ops): add baseline collect, compare and redact scripts`
- Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`

## Setup

- Command: `git fetch && git checkout -b ha-dr/t01-baseline origin/ha-dr/integration`
  - Result: created `ha-dr/t01-baseline` tracking `origin/ha-dr/integration`.
- Command: `export PATH=$HOME/.cache/jammy-tools/t07bin:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH`
- Command: the §5.1 Helm setup block.
  - Result: checksum `OK`; `helm version --short` returned `v4.3.2+g8346aaa`.

## Pre-implementation test failures

The three §4.1–4.3 tests were extracted verbatim and run before any implementation files were added. Each failed for the expected missing-target reason.

- Command: `bash ops/baseline/tests/test_lib.sh` — exit 1; `lib.sh: No such file or directory`.
- Command: `bash ops/baseline/tests/test_compare.sh` — exit 1; `FAIL identical state exits 0: exit 127, expected 0`, followed by the missing `compare.sh` path.
- Command: `bash ops/tests/test_redact.sh` — exit 127; missing `ops/redact.sh` path.

## Implementation verification

- Commands: `bash ops/baseline/tests/test_lib.sh`, `bash ops/baseline/tests/test_compare.sh`, and `bash ops/tests/test_redact.sh`.
  - Results: 16, 8, and 6 `PASS` lines respectively; all exited 0.
- Command: `shellcheck -x ops/baseline/*.sh ops/baseline/tests/*.sh ops/redact.sh ops/tests/*.sh`.
  - Result: exit 0 with no output.
- Command: `git diff --stat docs/backend/VERSIONS.md`.
  - Result: `1 file changed, 3 insertions(+)`.
- Code commit included the exact §3.1–3.6 scripts, §4.1–4.3 tests, and §5.3 VERSIONS rows.
- Live collection was not run in this implementation step; no operating state was changed.

## Raw logs

- `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/part-a-red-test-lib.log`
- `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/part-a-red-test-compare.log`
- `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/part-a-red-test-redact.log`
- `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/part-a-test-lib.log`
- `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/part-a-test-compare.log`
- `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/part-a-test-redact.log`
- `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/part-a-shellcheck.log`

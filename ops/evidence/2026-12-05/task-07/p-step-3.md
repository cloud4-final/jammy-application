# Task 7 Part P Step 3 evidence

- Commands: extracted the regenerated Step 3 diff from `task-07.md` with Python; applied it with `git apply --index`; ran `git diff --cached --check`; committed the implementation.
- Output summary: the patch applied cleanly and changed only `apps/portal-publisher/main.go` (32 insertions, 2 deletions). The worktree is clean after commit. Step 3 has no test command; verification is in Step 4.
- Raw log: `ops/evidence/2026-12-05/task-07/raw/p-step-3.log`.
- Code commit: `a599761fcc795e71657bda0c1f5d9e6a27856586` (`feat(portal-publisher): publish only while holding the lease`).

# Part H Step 1 — test patch

Commands: extracted the first Part H diff block from the plan into `/tmp/t07-h-step1.diff`; `git apply --index /tmp/t07-h-step1.diff`; `git diff --cached --check`; committed with `test(helm): cover leased replicas and RBAC`.

Result: the patch applied cleanly to the merged integration base. It adds the leader-election chart tests and updates the two portal-publisher rollout assertions. Code commit: `bcc08dbdf67a783e0e068a773ef4186ed06bb59c`.

Raw log: `ops/evidence/2026-12-05/task-07/raw/h-step-1.log`.

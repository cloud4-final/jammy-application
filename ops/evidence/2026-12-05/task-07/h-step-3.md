# Part H Step 3 — chart implementation

Commands: extracted the approved Step 3 diff block from the plan into `/tmp/t07-h-step3.diff`; `git apply --index /tmp/t07-h-step3.diff`; `git diff --cached --check`; committed with `feat(helm): two leased replicas for portal-publisher and plantsim`.

Result: the patch applied cleanly. It configures Kubernetes leader-election environment, service accounts and namespace Roles for portal-publisher and plantsim, two leased replicas and safe rolling updates, and updates site-A values and chart documentation. Code commit: `fcd20bd1a7f1ba9b53f0994d915e6602802679e6`.

Raw log: `ops/evidence/2026-12-05/task-07/raw/h-step-3.log`.

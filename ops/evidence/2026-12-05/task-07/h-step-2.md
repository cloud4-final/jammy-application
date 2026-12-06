# Part H Step 2 — expected failing test run

Command: with the requested jammy-tools PATH and `HELM_PLUGINS=$HOME/.cache/jammy-tools/plugins`, ran `make helm-test` after Step 1 and before implementation.

Result: expected red state observed exactly: 7 failed, 106 passed, 113 total; `make` exited 2. Failures are the two rollout assertions plus the new leased replica, plantsim, and RBAC assertions. Raw log: `ops/evidence/2026-12-05/task-07/raw/h-step-2.log`.

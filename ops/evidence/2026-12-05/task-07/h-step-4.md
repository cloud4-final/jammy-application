# Part H Step 4 — chart pass checks

Commands: with the requested jammy-tools PATH and Helm plugin path, ran `make helm-test`; then rendered the split chart with plantsim enabled and counted `^kind: Role$`.

Result: `113 passed, 113 total`; Helm lint passed for both mvp and split (`1 chart(s) linted, 0 chart(s) failed` each); kubeconform reported mvp `Valid: 26, Invalid: 0, Errors: 0` and split `Valid: 29, Invalid: 0, Errors: 0`; the rendered Role count was `2`. Both commands exited 0. Raw log: `ops/evidence/2026-12-05/task-07/raw/h-step-4.log`.

# Task 5 Step 1 evidence

- Commands run: `helm version --short`, `helm plugin list | grep unittest`, `kubeconform -v`, `k3d version | head -1`, `git diff --check`, and `git diff --cached --check`.
- Output summary: tool versions matched the plan (`v4.3.2+g8346aaa`, unittest `1.1.2`, kubeconform `v0.6.7`, k3d `v5.8.3`); both diff checks exited 0. Step 1 wrote the planned HA, spread, shutdown-toleration, split, and site-B tests. The `make helm-test` red verification is Step 2 and was not run in this step.
- Raw log: `ops/evidence/2026-12-05/task-05/logs/step-1-toolchain.log`
- Step commit: `b0ab126c7d8a8cf7a17207259e568fdccc204fb4` (`test(helm): add failing HA tests for spread, tolerations, PDB, priority and site values`).
- Changed live state: none.

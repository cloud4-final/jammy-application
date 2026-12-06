# Part H Step 4 — chart pass checks

Commands: with the requested jammy-tools PATH and Helm plugin path, ran `make helm-test`; then rendered the split chart with plantsim enabled and counted `^kind: Role$`.

Result: `113 passed, 113 total`; Helm lint passed for both mvp and split (`1 chart(s) linted, 0 chart(s) failed` each); kubeconform reported mvp `Valid: 26, Invalid: 0, Errors: 0` and split `Valid: 29, Invalid: 0, Errors: 0`; the rendered Role count was `2`. Both commands exited 0. Raw log: `ops/evidence/2026-12-05/task-07/raw/h-step-4.log`.

## Coordinator-directed site-A spread follow-up

After the full regression checks, the coordinator required `portal-publisher.spread` and `plantsim.spread` to be enabled in `deploy/helm/site-values/site-a.yaml`, using the existing `jammy` helper (`maxSkew: 1`, `topologyKey: kubernetes.io/hostname`, `whenUnsatisfiable: ScheduleAnyway`). Added `site_a_spreads_leased_replicas` in `tests/spread_test.yaml` to assert the full rendered constraint for both Deployments with site-A values. The test-first run failed only for this new case: 1 failed, 113 passed, 114 total because neither Deployment yet rendered the constraint (`raw/integration-site-a-spread-red.log`).

Follow-up code commit: `0986ae0e51259d4aaad2fe24f2e1832ed89f4585`. After that commit, `make helm-test` passed with 114/114 tests; lint passed twice; kubeconform reported mvp `Valid: 26` and split `Valid: 29` with zero invalid resources or errors; the Role count remained `2`. Logs: `raw/integration-post-spread-helm-test.log` and `raw/integration-post-spread-role-count.log`.

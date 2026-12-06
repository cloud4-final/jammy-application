# Task 10 Step 4 — final evidence summary

## `make helm-test`

Command exit code: 0.

```text
helm unittest "deploy/helm/jammy-platform"

### Chart [ jammy-platform ] deploy/helm/jammy-platform

 PASS  archiver instances	deploy/helm/jammy-platform/tests/archiver_test.yaml
 PASS  aws site values alignment	deploy/helm/jammy-platform/tests/aws_values_test.yaml
 PASS  control events	deploy/helm/jammy-platform/tests/control_events_test.yaml
 PASS  operator dashboard	deploy/helm/jammy-platform/tests/dashboard_test.yaml
 PASS  evt-relay	deploy/helm/jammy-platform/tests/evt_relay_test.yaml
 PASS  high availability placement and priority	deploy/helm/jammy-platform/tests/ha_test.yaml
 PASS  ingest deployments	deploy/helm/jammy-platform/tests/ingest_test.yaml
 PASS  migration metadata	deploy/helm/jammy-platform/tests/migrate_test.yaml
 PASS  mvp data path	deploy/helm/jammy-platform/tests/mvp_test.yaml
 PASS  admin ingress policy	deploy/helm/jammy-platform/tests/networkpolicy_test.yaml
 PASS  portal-publisher rollout	deploy/helm/jammy-platform/tests/portal_publisher_test.yaml
 PASS  s3 dedicated secret, ca bundle, and nats url secret	deploy/helm/jammy-platform/tests/s3_nats_secret_test.yaml
 PASS  workload secret configuration	deploy/helm/jammy-platform/tests/secrets_test.yaml
 PASS  internal services	deploy/helm/jammy-platform/tests/services_test.yaml
 PASS  workload shutdown configuration	deploy/helm/jammy-platform/tests/shutdown_test.yaml
 PASS  site-a jetstream values	deploy/helm/jammy-platform/tests/site_a_jetstream_test.yaml
 PASS  split control path	deploy/helm/jammy-platform/tests/split_test.yaml
 PASS  soft node spreading	deploy/helm/jammy-platform/tests/spread_test.yaml

Charts:      1 passed, 1 total
Test Suites: 18 passed, 18 total
Tests:       109 passed, 109 total
Snapshot:    0 passed, 0 total
Time:        963.701042ms

Validating mvp
==> Linting deploy/helm/jammy-platform
[INFO] Chart.yaml: icon is recommended

1 chart(s) linted, 0 chart(s) failed
Summary: 23 resources found in 1 file - Valid: 23, Invalid: 0, Errors: 0, Skipped: 0
Validating split
==> Linting deploy/helm/jammy-platform
[INFO] Chart.yaml: icon is recommended

1 chart(s) linted, 0 chart(s) failed
Summary: 26 resources found in 1 file - Valid: 26, Invalid: 0, Errors: 0, Skipped: 0

exit_code=0
```

## `git log --oneline origin/ha-dr/integration..HEAD`

```text
3f0ae25 docs(evidence): task 10 step 3b
3c13ecc docs(evidence): record task 10 step 3b ruling checks
c8298a4 docs(evidence): task 10 step 3
f6b07e7 docs(evidence): record task 10 R3 node-stop test
8653dea docs(evidence): task 10 step 2
fa9cae1 fix(helm): align site-a JetStream values with live R3 streams
dbd0ac2 docs(evidence): task 10 step 1
da5f452 test(helm): expect site-a JetStream R3 and live stream limits
```

## `git diff --stat origin/ha-dr/integration -- . ':!ops/evidence'`

```text
 .../tests/site_a_jetstream_test.yaml               | 77 ++++++++++++++++++++++
 deploy/helm/site-values/site-a.yaml                |  8 ++-
 2 files changed, 84 insertions(+), 1 deletion(-)
```

## Output summary

- The branch log contains only the Task 10 Step 1, Step 2, Step 3, and Step 3b commits and their required evidence commits.
- The non-evidence diff contains exactly `deploy/helm/jammy-platform/tests/site_a_jetstream_test.yaml` and `deploy/helm/site-values/site-a.yaml`.
- Step 3's first fault run did not meet its original <5 s gap and 120 s replica-current criteria. Step 3b passed the lead ruling checks: duplicate equalities were zero, non-202 stored events equaled `extra`, `lost <= 0`, all streams caught up within about 20.4 s, and cleanup counts were zero. The gap values were recorded under the conditional limit.

## Commit hashes

Task 6 code commit under test:

- `9a271842b55a0c13a81aa610456473538ef7c750` — retry publishes across JetStream leader changes; scope readiness to own stream.

Task 10 branch commits included in the branch log above:

- `da5f45220357ee6975693a7c0ad11c1942b7864f` — `test(helm): expect site-a JetStream R3 and live stream limits`
- `dbd0ac21c1cdfbcdf05fbd83e26685a6df0dc115` — `docs(evidence): task 10 step 1`
- `fa9cae1a9e9ef4122c7d93453618816bf307b2e6` — `fix(helm): align site-a JetStream values with live R3 streams`
- `8653dea6918bad2542d73fc367cd2b507354c416` — `docs(evidence): task 10 step 2`
- `f6b07e71b0398d539ca6d4eedb761f9b89e8e50a` — `docs(evidence): record task 10 R3 node-stop test`
- `c8298a4faec0079d2c0fa30e61d33aa259d54c97` — `docs(evidence): task 10 step 3`
- `3c13ecc95300a186dc9f63acffef9df27e979ba0` — `docs(evidence): record task 10 step 3b ruling checks`
- `3f0ae25368a73b162b56b227624c50873b33b40b` — `docs(evidence): task 10 step 3b`

## Live changes

- none

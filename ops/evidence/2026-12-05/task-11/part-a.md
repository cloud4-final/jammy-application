# Task 11 Part A: chart evidence

Date: 2026-12-06

Branch: `ha-dr/t11-part-a`

Base: `4a91533f1cadfb9a9a440cd7496bafb61590a6b5` (`origin/ha-dr/integration` at branch creation)

Implementation commit: `70aedf86bdb52bde68327bdac9dc504e5e3b1a3d`

The fetched integration head was `4a91533`, a merge of Task 1 follow-up `f43cd84` over `a8eef3d`. The coordinator confirmed both commits only change ops/baseline files. For the required site-a parity check, `4a91533` is the comparison base; it has the same chart as plan base `5b47231`.

## TDD record

Added `deploy/helm/jammy-platform/tests/dr_test.yaml` before implementation. The first `make helm-test` attempt found no Helm unittest plugin (`unknown command "unittest" for "helm"`). I unpacked the pre-cached Helm unittest v1.1.2 macOS ARM64 plugin under `~/.cache/jammy-tools/helm-plugins/unittest` after verifying its SHA-256 against the cached checksum, then set `HELM_PLUGINS` for Helm commands.

With the plugin available, the intended red run failed in `site-b disaster recovery`: dashboard and plantsim had no `priorityClassName`; dispatcher lacked `AWS_REGION` and `DYNAMODB_ENDPOINT`; and `site-b-active.yaml` did not exist. Result: 1 suite failed, 19 passed; 4 tests failed, 3 errored, 115 passed (119 total).

## Implementation

- Added an app-level `priorityClassName` override with the approved enum and used it for dashboard, plantsim, and portal-publisher.
- Added the production AWS region and empty DynamoDB endpoint to Site B standby values.
- Added the approved Site B active overlay and the disaster-recovery Helm tests.

## Verification

Toolchain environment used:

```sh
export PATH=$HOME/.cache/jammy-tools/t07bin:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
export HELM_PLUGINS=$HOME/.cache/jammy-tools/helm-plugins
HELM=$HOME/.cache/jammy-tools/bin/helm
make helm-test
```

Result: PASS. Helm unittest reported 20/20 suites and 119/119 tests passed, including `site-b disaster recovery`. Helm lint passed for MVP and split; kubeconform found 26/26 valid MVP resources and 29/29 valid split resources, with zero invalid resources or errors.

Active Site B render validation:

```sh
$HELM template jammy-platform deploy/helm/jammy-platform -n jammy \
  -f deploy/helm/site-values/site-b.yaml \
  -f deploy/helm/site-values/site-b-active.yaml \
  --set-string global.image.tag=0.1.0-1234567 |
  kubeconform -strict -summary -kubernetes-version 1.37.2
```

Result: 40 resources valid, 0 invalid, 0 errors, 0 skipped.

Site A parity check archived base `4a91533` and rendered it and the working chart with the same command and values:

```sh
BASE_TREE=$(mktemp -d)
git archive 4a91533 deploy | tar -x -C "$BASE_TREE"
render_site_a() {
  "$HELM" template jammy-platform "$1/deploy/helm/jammy-platform" -n jammy \
    -f "$1/deploy/helm/site-values/site-a.yaml" \
    --set-string global.image.tag=0.1.0-1234567 \
    --set-string global.s3.endpoint=https://s3.test.invalid
}
render_site_a "$BASE_TREE" > "$BASE_TREE/site-a-base.yaml"
render_site_a . > "$BASE_TREE/site-a-work.yaml"
diff -u "$BASE_TREE/site-a-base.yaml" "$BASE_TREE/site-a-work.yaml"
```

`diff -u` produced no output: 0 diff lines. `git diff --check` passed.

No SSH, live clusters, VMs, Docker containers, or k3d were used.

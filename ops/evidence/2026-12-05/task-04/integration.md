# Task 4 integration regression evidence

Branch: `YangJunMan/t04-archiver`

Base: `origin/ha-dr/integration` at `6cc7ab9ee195e76e253a29199b6303268113a783`

Part A merge: `ab1a2c871110213e80b37e2a1b6c940e1b5ac638`

Part B merge, code tested: `4d6fe81f7f9b5606f2f335876b35ba69be848cd6`

All command output was captured under `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/`.

Each shell exported this toolchain path before running commands:

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$HOME/.cache/jammy-tools:$PATH
```

## Go regression

Command: `go test -race -count=1 ./...`

Result: exit 1. All `apps/archiver-go` packages passed. `apps/processor-go` failed in `TestFencedProcessorWaitsToPullAndRecovers` with `timed out waiting for PostgreSQL` after 41.07 seconds; no other packages failed. The test source is unchanged from the integration base. Log: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/integration-go-test.log`.

Following the coordinator's instruction to retry the unchanged processor test once, command: `go test -race -count=1 ./apps/processor-go/`

Result: exit 0 (`apps/processor-go` passed in 56.258 seconds). The full `./...` command was not rerun. Log: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/integration-processor-retry.log`.

## Lint

Command: `golangci-lint run ./...`

Result: exit 0, `0 issues.` Log: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/integration-golangci-lint.log`.

## Helm

Command: `HELM_PLUGINS=$HOME/.cache/jammy-tools/plugins make helm-test`

Result: exit 0; 102/102 Helm tests passed, both chart lint runs reported 1 chart linted and 0 failed, and kubeconform reported 0 invalid resources and 0 errors for both mvp and split. Logs: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/integration-helm-test.log`.

## Render identity against integration base

Command:

```bash
tmp=$(mktemp -d)
git archive origin/ha-dr/integration deploy/helm/jammy-platform | tar -x -C "$tmp"
for arm in mvp split; do
  C=deploy/helm/jammy-platform
  diff <(helm template jammy-platform "$tmp/$C" --namespace jammy -f "$tmp/$C/values-$arm.yaml" -f "$tmp/$C/tests/site-values.yaml") <(helm template jammy-platform "$C" --namespace jammy -f "$C/values-$arm.yaml" -f "$C/tests/site-values.yaml")
  printf '%s\n' "$arm identical"
done
```

Result: `mvp identical`; `split identical`. Log: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/integration-render-identity.log`.

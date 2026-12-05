# Task 4 rebase evidence

Date: 2026-12-05

Branch: `YangJunMan/t04-archiver`

Original checkout: `10dc5a6caf09392c00ca2299e8dd035e3e681a0d`

Rebased onto `origin/ha-dr/integration` at `7ac64ee389de398df6932de0945581c02a95c203`. The rebase completed without conflicts; the resulting merge base is the new base commit. The source HEAD used for these checks was `89a7c053cf82831acfdb1c5b6be5c904a1a66f75`.

Rebase commands:

```sh
git fetch origin
git rebase origin/ha-dr/integration
```

Toolchain: Go 1.27.4, golangci-lint 2.14.0, Helm 4.3.2, kubeconform from `$HOME/.cache/jammy-tools`.

## Checks

| Command or check | Result | Raw log |
| --- | --- | --- |
| `go test -race -count=1 ./apps/archiver-go/...` | Passed, all 6 packages. | `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/rebase-archiver-go.log` |
| `go test -race -count=1 ./...` | Passed, all packages; first attempt succeeded, with no Docker startup timeout and no retry. | `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/rebase-go-all-attempt-1.log` |
| `golangci-lint run ./...` | Passed: `0 issues.` | `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/rebase-golangci-lint.log` |
| `HELM_PLUGINS=$HOME/.cache/jammy-tools/plugins make helm-test` | Passed: 108/108 tests; mvp and split each linted with 0 failed charts; kubeconform reported 0 invalid and 0 errors for both profiles. | `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/rebase-helm-test.log` |
| Garage render identity: archive the chart from `origin/ha-dr/integration` and diff its `helm template` output against this branch for `values-mvp.yaml` and `values-split.yaml`, each with `tests/site-values.yaml`. | Passed: `mvp garage render identical`; `split garage render identical`. | `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/rebase-garage-render-identity.log` |
| AWS render: render mvp and split with `helm template ... --set global.archive.store=aws`, parse the YAML, and assert the archiver AWS region and path-style values, no archiver endpoint or CA bundle/mount, and the portal-publisher S3 endpoint remains configured. | Passed for both profiles. | `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-04/rebase-aws-render.log` |

No secrets were included in this evidence or the command logs.

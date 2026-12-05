# Task 2 Step 5 evidence

## Run and wall time

- Workflow: `backend`, `push` on `main`; run [47469771040](https://github.com/cloud4-final/jammy-application/actions/runs/47469771040), merge commit `9189753cc5b9218edffa06bbf95b07bfdefafaac`.
- Commands: `gh run list -R cloud4-final/jammy-application -w backend -b main -e push -L 1 --json databaseId --jq '.[0].databaseId'`; `gh run watch 47469771040 -R cloud4-final/jammy-application --exit-status`; `wall 47469771040 1`; `jobs 47469771040 1`; `gh run rerun 47469771040 -R cloud4-final/jammy-application`; `gh run watch 47469771040 -R cloud4-final/jammy-application --exit-status`; `wall 47469771040 2`; `jobs 47469771040 2`; `gh run view 47469771040 -R cloud4-final/jammy-application --attempt 1 --log --job 145517515238`; `gh run view 47469771040 -R cloud4-final/jammy-application --attempt 2 --log --job 145519660564`.
- Attempt 1 completed successfully in 488 seconds. Because 488 is at least 480 seconds, it was rerun once as required.
- Attempt 2 completed successfully in 386 seconds and is the judged result (< 480 seconds). All 29 jobs succeeded in both attempts.

## Per-job durations

Durations are seconds from the Actions jobs API. Both attempts concluded `success` for every listed job.

| Job | Attempt 1 | Attempt 2 |
|---|---:|---:|
| Detect backend changes | 8 | 16 |
| Check contracts, workflows, and image tags | 42 | 50 |
| Test Helm chart | 30 | 24 |
| Lint and test Go | 251 | 92 |
| Python / operator-dashboard | 30 | 25 |
| Python / delivery-scripts | 15 | 20 |
| Python / ingest-py | 49 | 50 |
| Python / jammy-common | 19 | 25 |
| Python / processor-py | 98 | 89 |
| Python / archiver-py | 108 | 95 |
| Build and scan / portal-publisher | 131 | 150 |
| Build and scan / dispatcher | 107 | 137 |
| Build and scan / ingest-go | 110 | 127 |
| Build and scan / processor-go | 98 | 114 |
| Build and scan / operator-dashboard | 148 | 64 |
| Build and scan / plantsim | 108 | 107 |
| Build and scan / archiver-go | 124 | 181 |
| Build and scan / migrate | 90 | 75 |
| Build and scan / instruction-api | 111 | 110 |
| Publish and sign / instruction-api | 28 | 33 |
| Publish and sign / migrate | 31 | 21 |
| Publish and sign / processor-go | 29 | 31 |
| Publish and sign / archiver-go | 19 | 15 |
| Publish and sign / plantsim | 28 | 21 |
| Publish and sign / operator-dashboard | 25 | 22 |
| Publish and sign / ingest-go | 23 | 28 |
| Publish and sign / dispatcher | 31 | 27 |
| Publish and sign / portal-publisher | 22 | 28 |
| Retag unchanged images | 36 | 41 |

## Legacy retags

Both attempts logged these four retags from source tag `0.1.0-0078dd3` to the new `0.1.0-9189753` tag. The workflow prints the destination tag before the arrow and the source tag after it; the lines below are verbatim:

```text
ghcr.io/cloud4-final/jammy-application/ingest-py:0.1.0-9189753 -> 0.1.0-0078dd3 (sha256:9ae00f6b123d863966d22d135135ecaf888ed8a0afca780cfdc58f1663dcb374)
ghcr.io/cloud4-final/jammy-application/processor-py:0.1.0-9189753 -> 0.1.0-0078dd3 (sha256:19aedaea82beca3d49b01f4bd44f126021b24613be6c26dbd1959c09c36b3bb7)
ghcr.io/cloud4-final/jammy-application/archiver-py:0.1.0-9189753 -> 0.1.0-0078dd3 (sha256:76f725ae3e41a3ab8f7179884e0b6c45fe4a2aa2104877d1d11c99514b20940a)
ghcr.io/cloud4-final/jammy-application/evt-relay:0.1.0-9189753 -> 0.1.0-0078dd3 (sha256:7e8095e4b466bc79df55a859b1734283dff2005e4df7d2e44b2ddb7bb2b59c01)
```

## Manifest check and live state

- Commands: `git fetch origin main`; `tag="0.1.0-$(git rev-parse --short=7 origin/main)"`; for each service in `instruction-api operator-dashboard dispatcher portal-publisher ingest-go ingest-py processor-go processor-py archiver-go archiver-py evt-relay migrate plantsim`, run `docker buildx imagetools inspect "ghcr.io/cloud4-final/jammy-application/$service:$tag" --format '{{json .Manifest}}' | jq -r '[.manifests[]|select(.platform.os=="linux")|.platform.architecture]|sort|join(",")'`.
- `origin/main` was `9189753`; tag was `0.1.0-9189753`. All 13 manifests reported `amd64,arm64`: `instruction-api`, `operator-dashboard`, `dispatcher`, `portal-publisher`, `ingest-go`, `ingest-py`, `processor-go`, `processor-py`, `archiver-go`, `archiver-py`, `evt-relay`, `migrate`, `plantsim`.
- Changed live state: GHCR tags `0.1.0-9189753` for 13 services.

## Run annotation

The contracts job and workflow run concluded successfully in both attempts. The Actions API also reports a failure-level annotation on `.github:17` with message `No such file or directory` in both attempts; the job logs show this alongside `diff` messages for absent generated protobuf files during the Protobuf drift-detection test. The annotation and logs are preserved below; the workflow was not changed.

## Raw output

Raw files are under `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/ci/`:

- Run ID and rerun: `task2-main-push-run-id.txt`, `task2-main-push-rerun.txt`.
- Attempt 1: `task2-main-push-a1-watch.txt`, `task2-main-push-a1-wall.txt`, `task2-main-push-a1.txt`, `task2-main-push-a1-summary.json`, `task2-main-push-a1-job-times.tsv`, `task2-main-push-a1-retag.log`, `task2-main-push-a1-contracts.log`, `task2-main-push-a1-contracts-annotations.json`.
- Attempt 2: `task2-main-push-a2-watch.txt`, `task2-main-push-a2-wall.txt`, `task2-main-push-a2.txt`, `task2-main-push-a2-summary.json`, `task2-main-push-a2-job-times.tsv`, `task2-main-push-a2-retag.log`, `task2-main-push-a2-contracts.log`, `task2-main-push-a2-contracts-annotations.json`.
- Per-job durations: `task2-main-push-job-durations.txt`.
- Manifest check and fetch output: `task2-main-push-manifests.txt`, `task2-main-push-fetch-main.txt`.

Code commit for the CI measurement: none. The evidence commit records this file only.

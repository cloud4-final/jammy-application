# Task 11 Step 1 — Isolated environment

Date: 2026-12-06 (Asia/Seoul)  
Result: PASS  
Repository commit exercised: `c148b8b` (`fix(ops): honor 40 MB/s drill threshold`)

## Command

```sh
export PATH=$HOME/.cache/jammy-tools/t07bin:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
HELM=$HOME/.cache/jammy-tools/bin/helm
export HELM_PLUGINS=$HOME/.cache/jammy-tools/helm-plugins
export JAMMY_FINAL_PROJECT_ROOT=/Users/yang/orca/projects/Final-Project
ops/dr/drill-isolated.sh up
```

The command was run with output captured as `attempt-10-console.log`. It exited 0 and printed:

```text
UP_OK run=20261206-144207
```

The full `up` assertions passed: all nine drill images built for tag `0.1.0-c148b8b`; the eight database migrations completed; the three local AWS resources initialized; both raw NATS streams reported discard policy `old`; the initial lease was holder A at epoch 1; A POST returned 202, standby B POST returned 503, and the replicated B GET returned 200 after the standby readiness and probe-row checks. The missing-S3 refusal returned exit 12 with `ERROR s3-secret-missing`, left the lease and standby unchanged, and printed `S3_REFUSAL_OK` after restoring the S3 mode.

## Load measurement

The first measurement achieved `39.9432532 MB/s` (`40.01718368333333 MB/s` during the measurement window), below the assigned 40 MB/s threshold. The drill used `--wire-mb-s 5` for each of two targets, or 10 MB/s aggregate, and recorded `achieved_MB_s=39.9432532 below 40` with the Mac 8 CPU / 7.6 GiB limit as the reason. The fallback measurement achieved `9.921609492307693 MB/s`. Host free space was `54.58 GiB` as the proxy for Docker free space, so the disk threshold did not trigger the fallback.

## Preflight and final state

Before `up`, every §0–2 drill port was clear; `docker info` succeeded on Docker Server 28.3.0; no Compose project, k3d cluster, drill container, drill volume, or loadgen process was present; and the host had 55 GiB free. After `up`, pg-b reported `running healthy` and all drill services were running in project `jammy-drill`.

Changed live state: none. The isolated local Docker Compose environment is left up for Step 2; no live cluster or VM was accessed.

## Plan correction and fixes during the drill

The §6.1 table says plantsim needs no settings, but the executable requires `SITE_ID`. A source audit found that missing value for both plantsim services and no other missing required setting among the Step 1 runtime services; `plantsim-a` and `plantsim-b` now have `SITE_ID=jammy-a` and `SITE_ID=jammy-b` respectively.

The following separate fixes were committed and pushed before the successful run:

- `348b16b` — build each drill image tag once.
- `bfc09e4` — use the migration env wrapper in the drill.
- `8b0a251` — pass the action to the drill AWS bootstrap.
- `8a3f82a` — use local credentials for the drill lease.
- `f8e8b4c` — configure plantsim site IDs.
- `ce2329d` — run the drill standby as postgres.
- `682fe20` — wait for B standby readiness and replicated probe visibility.
- `c148b8b` — apply the 40 MB/s load fallback threshold and record the correct reason.

## Raw artifacts

`/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-144207/`

- `attempt-10-console.log`, `attempt-10-compose-ps-a.txt`, `attempt-10-pg-b-health.txt`
- `aws-init.log`, `lease-init.json`, `dr.log`
- `raw-a1-before.json`, `raw-a1-after.json`, `raw-a2-before.json`, `raw-a2-after.json`
- `s3-refusal.status`, `s3-refusal.log`
- `loadgen-build.log`, `loadgen-20mb.log`, `loadgen-5mb.log`, `loadgen-rate.txt`, `loadgen-fallback.txt`, `wire-mb-s.txt`, `disk-space-check.txt`, `docker-system-df.txt`

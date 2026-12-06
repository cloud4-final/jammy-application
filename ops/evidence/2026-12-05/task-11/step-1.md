# Task 11 Step 1 — Isolated environment

Date: 2026-12-06 (Asia/Seoul)  
Result: PASS (final run)
Repository commit exercised: `34a9277` (`fix(ops): use approved 36 MB/s threshold`)

## Superseded result

The Step 1 result in evidence commit `0f2a0a2` for run `20261206-144207` is superseded. That run completed `UP_OK` under commit `c148b8b`, but used a 40 MB/s fallback threshold. The coordinator clarified that the approved plan §6.3 threshold is `<36 MB/s` (or host free space below 20 GB). The attempt-10 environment was removed before retry; its console, measurements, Compose state, and down output remain under `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-144207/`.

## Command

```sh
export PATH=$HOME/.cache/jammy-tools/t07bin:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
HELM=$HOME/.cache/jammy-tools/bin/helm
export HELM_PLUGINS=$HOME/.cache/jammy-tools/helm-plugins
export JAMMY_FINAL_PROJECT_ROOT=/Users/yang/orca/projects/Final-Project
ops/dr/drill-isolated.sh up
```

The command was run with output captured as `attempt-11-console.log`. It exited 0 and printed:

```text
UP_OK run=20261206-145025
```

The full `up` assertions passed: all nine drill images built for tag `0.1.0-34a9277`; the eight database migrations completed; the three local AWS resources initialized; both raw NATS streams reported discard policy `old`; the initial lease was holder A at epoch 1; A POST returned 202, standby B POST returned 503, and the replicated B GET returned 200 after the standby readiness and probe-row checks. The missing-S3 refusal returned exit 12 with `ERROR s3-secret-missing`, left the lease and standby unchanged, and printed `S3_REFUSAL_OK` after restoring the S3 mode.

## Load measurement

The first measurement achieved `39.93522306153846 MB/s` (`40.00905736666667 MB/s` during the measurement window). This is above the approved 36 MB/s threshold, so the drill kept `--wire-mb-s 20` for each target (40 MB/s aggregate); no fallback was triggered. `loadgen-rate.txt` records the achieved rate, and `wire-mb-s.txt` contains `20`. Host free space was `54.57 GiB` as the proxy for Docker free space, above the 20 GB fallback threshold.

## Preflight and final state

Before `up`, every §0–2 drill port was clear; `docker info` succeeded on Docker Server 28.3.0; no Compose project, k3d cluster, drill container, drill volume, or loadgen process was present; and the host had 55 GiB free. After `up`, pg-b reported `running healthy` and all drill services were running in project `jammy-drill`.

Changed live state: none. The isolated local Docker Compose environment is left up for Step 2; no live cluster or VM was accessed.

## Plan correction and fixes during the drill

The §6.1 table says plantsim needs no settings, but the executable requires `SITE_ID`. A source audit found that missing value for both plantsim services and no other missing required setting among the Step 1 runtime services; `plantsim-a` and `plantsim-b` now have `SITE_ID=jammy-a` and `SITE_ID=jammy-b` respectively.

The following separate fixes were committed and pushed during the drill:

- `348b16b` — build each drill image tag once.
- `bfc09e4` — use the migration env wrapper in the drill.
- `8b0a251` — pass the action to the drill AWS bootstrap.
- `8a3f82a` — use local credentials for the drill lease.
- `f8e8b4c` — configure plantsim site IDs.
- `ce2329d` — run the drill standby as postgres.
- `682fe20` — wait for B standby readiness and replicated probe visibility.
- `c148b8b` — temporarily applied a 40 MB/s load fallback threshold; this run was superseded after the coordinator clarified the approved plan threshold.
- `34a9277` — restore the approved `<36 MB/s` condition with the corrected non-inverted logic and reason text.

fix commits 348b16b..34a9277 were pushed without the Co-Authored-By trailer; not rewritten because evidence references their shas

## Raw artifacts

`/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-145025/`

- `attempt-11-console.log`, `attempt-11-compose-ps-a.txt`, `attempt-11-pg-b-health.txt`
- `aws-init.log`, `lease-init.json`, `dr.log`
- `raw-a1-before.json`, `raw-a1-after.json`, `raw-a2-before.json`, `raw-a2-after.json`
- `s3-refusal.status`, `s3-refusal.log`
- `loadgen-build.log`, `loadgen-20mb.log`, `loadgen-rate.txt`, `wire-mb-s.txt`, `disk-space-check.txt`, `docker-system-df.txt`

# Task 11 Step 2 — A to B failover

Date: 2026-12-06 (Asia/Seoul)  
Result: PASS  
Step command commit: `9945165` (`fix(ops): persist drill image tag`)  
Active image tag: `0.1.0-34a9277` from the Step 1 run directory's `image-tag` file.

## Command

```sh
export PATH=$HOME/.cache/jammy-tools/t07bin:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
HELM=$HOME/.cache/jammy-tools/bin/helm
export HELM_PLUGINS=$HOME/.cache/jammy-tools/helm-plugins
export JAMMY_FINAL_PROJECT_ROOT=/Users/yang/orca/projects/Final-Project
ops/dr/drill-isolated.sh a-to-b
```

The command exited 0. It started the client and load generator, waited 60 seconds, stopped `pg-a` and `nats-a`, sent five SQS instructions, promoted B, waited 30 seconds, stopped the client and load generator, drained SQS, read the B database IDs, and generated the measurement report. The promotion log reports `TAKEOVER previous_holder=A epoch=2` and `PROMOTED epoch=2`.

## Results

`a-to-b.json` reports:

```json
{"switch_seconds":18.223,"lost_instructions":[],"split_brain_writes":0,"sqs_rows":5}
```

The run returned lease holder B at epoch 2. The B fence row is `jammy-b|2|t|f|t` (holder set, not fenced, renewed within ten seconds); pg-b is no longer in recovery. The SQS ID file has five entries, the queue drained to zero messages, and the active B database contains five SQS rows. The dispatcher-b log has zero `Lease renewal failed` lines. Since Step 1 verified the missing-S3 refusal path, this run kept `s3-mode=present`; B activation recorded `activate` in `activate.log`.

The client and load generator were stopped after the measurement; the run's `pids` file is empty. The environment is left in the state Step 3 expects: B active, `pg-a` and `nats-a` stopped, and the remaining isolated services running.

## Expected vs actual

The paths below are relative to the raw artifact directory listed below.

| Check | Expected | Actual | Raw path |
|---|---|---|---|
| `switch_seconds` | `< 60` | `18.223` | `a-to-b.json` |
| `lost_instructions` | `0` | `0` | `a-to-b.json` |
| `split_brain_writes` | `0` | `0` | `a-to-b.json` |
| SQS rows | `5` | `5` | `a-to-b.json`, `sqs-ids.txt` |
| Lease holder and epoch | `B`, epoch increased from `1` to `2` | `B`, epoch `2` | `lease-init.json`, `a-to-b.env`, `lease-after-a-to-b.json` |
| pg-b recovery state | `f` after promotion | `f` | `pg-b-recovery-after-a-to-b.txt` |
| jammy-b fence | epoch `2`, holder, unfenced, recently renewed | `jammy-b|2|t|f|t` | `b-fence-after-a-to-b.txt` |
| Dispatcher B renewal failures | `0` | `0` | `dispatcher-b-step-2.log` |
| Compose image tag | `0.1.0-34a9277` from Step 1 | `0.1.0-34a9277` | `image-tag` |

## Verification

- Existing shell suites: `test_promote_b.sh` passed 11 checks; `test_demote_a.sh` passed 14 checks.
- ShellCheck passed for `ops/dr/drill-isolated.sh` and `ops/dr/env/compose.sh`.
- `docker compose -f ops/dr/drill/compose.yml -p jammy-drill config -q` passed.
- The image-tag resolver fix (`9945165`) uses the saved run tag for subsequent commands; no image alias was created.

Changed live state: none. No live cluster or VM was accessed; only the isolated `jammy-drill` Compose state changed for the drill.

## Raw artifacts

`/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-145025/`

- `step-2-console.log`, `step-2-compose-ps-a.txt`, `a-to-b.env`, `a-to-b.log`, `a-to-b.json`
- `image-tag`, `lease-after-a-to-b.json`, `b-fence-after-a-to-b.txt`, `pg-b-recovery-after-a-to-b.txt`
- `dispatcher-b-step-2.log`, `activate.log`, `sqs-ids.txt`, `a-to-b-sqs-drained.json`
- `client.jsonl`, `db-ids.txt`, `loadgen-a-to-b.log`, `pids`

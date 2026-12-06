# Task 11 Step 3 — Rejoin A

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
ops/dr/drill-isolated.sh rejoin
```

The command exited 0, printed `REJOINED`, and produced the rejoin measurement report. It started the client, restarted `pg-a` and `nats-a`, checked A's old-site behavior, measured `old_db_rows` on pg-a using `T_DB` from `a-to-b.env`, rewound A from B, verified A as a read-only streaming standby, then stopped the client.

## Expected vs actual

The paths below are relative to the raw artifact directory listed below.

| Check | Expected | Actual | Raw path |
|---|---|---|---|
| A POST before rejoin | `503` | `503` (Step 3 assertion passed) | `step-3-console.log` |
| A GET for the successful B instruction | `200` | `200` (Step 3 assertion passed) | `step-3-console.log` |
| `old_db_rows` on pg-a using `T_DB=1796537114.353864` | `0` | `0` | `rejoin.env`, `a-to-b.env` |
| `demote-a.sh rejoin` | exit `0`, `REJOINED` | exit `0`, `REJOINED` | `rejoin.log`, `step-3-console.log` |
| A PostgreSQL state | recovery `t`, WAL receiver `streaming` | `t` | `pg-a-standby-after-rejoin.txt` |
| INSERT on A | refused as read-only | `ERROR: cannot execute INSERT in a read-only transaction` | `rejoin-readonly.log` |
| A POST after rejoin | `503` | `503` (Step 3 assertion passed) | `step-3-console.log` |
| `lost_instructions` | `0` | `0` | `rejoin.json` |
| `split_brain_writes` | `0` | `0` | `rejoin.json`, `rejoin.env` |

The report is `{"switch_seconds":18.223,"lost_instructions":[],"split_brain_writes":0,"sqs_rows":5}`. Lease holder remained B at epoch 2. After the rejoin, A is a streaming standby and B remains active. The isolated environment is left in the state Step 4 expects.

## Raw artifacts

`/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill/20261206-145025/`

- `step-3-console.log`, `step-3-compose-ps-a.txt`, `image-tag`
- `a-to-b.env`, `rejoin.env`, `rejoin.log`, `rejoin.json`, `rejoin-readonly.log`
- `pg-a-standby-after-rejoin.txt`, `lease-after-rejoin.json`
- `client.jsonl`, `pids`

Changed live state: none. No live cluster or VM was accessed; the isolated `jammy-drill` environment remains up with B active and A rejoined as a streaming standby.

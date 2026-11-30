# Operator dashboard

The dashboard shows current solar output, recent instructions, the dispatcher’s
stored ranking, incidents, and per-plant telemetry. It submits new instructions
through the instruction API. The dispatcher populates the ranking in
`ALLOCATION_MODE=ranking`. Normal and abnormal counts reflect the stored
ranking, so those counts can be empty before the first refresh.

kW values use three decimal places. Cumulative and ACKed reduction are sums of
ACKed command kW. Observed reduction comes from compliance records. In a
plantsim environment where simulated commands do not affect telemetry, any
observed reductions shown from seeded compliance records are fixture data.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `SITE_ID` | required | Site identifier |
| `DATABASE_URL` or `DATABASE_URL_FILE` | required | PostgreSQL connection, with migrations through 0004 applied |
| `DASHBOARD_USERS_FILE` | required | Path to a JSON object mapping Basic auth usernames to passwords |
| `DASHBOARD_HMAC_SECRET_FILE` or `DASHBOARD_HMAC_SECRET` | required | HMAC secret for the fixed key ID `dashboard`. The file takes precedence. |
| `INSTRUCTION_API_URL` | required | Instruction API HTTP(S) origin, such as `http://127.0.0.1:18080` |
| `ALLOCATION_STATE_MAX_AGE` | `120s` | Maximum age for current output. Use the dispatcher’s setting. |
| `COMPLIANCE_GRACE_SECONDS` | `120` | Grace period before the observation bucket. Use the dispatcher’s setting. |
| `HTTP_PORT` | `8080` | Authenticated dashboard |
| `ADMIN_PORT` | `9090` | `/livez`, `/readyz` (PostgreSQL), and `/metrics` |

Add the same HMAC secret under `dashboard` in instruction-api’s
`HMAC_KEYS_FILE` JSON. The dashboard uses PostgreSQL transactions in
`REPEATABLE READ READ ONLY` and signs the original JSON bytes server-side. Open
the dashboard through its own origin so the browser sends a matching `Origin`
on submissions.

## Local run and verification

Start a migrated PostgreSQL database and instruction-api. The
[Compose guide](../../deploy/compose/README.md) describes starting the
infrastructure with `make up-mvp`. If using the Compose instruction-api on
port 18080, make sure its effective keys file includes `dashboard`. You can
also run instruction-api directly against the migrated database:

```sh
SITE_ID=local HTTP_PORT=18080 ADMIN_PORT=19093 \
  uv run --package instruction-api python -m instruction_api.main
```

Set `DATABASE_URL` and `HMAC_KEYS_FILE` for that process. With `DATABASE_URL`,
`DASHBOARD_USERS_FILE`, and `DASHBOARD_HMAC_SECRET_FILE` set in the dashboard
shell, run from the repository root:

```sh
SITE_ID=local INSTRUCTION_API_URL=http://127.0.0.1:18080 \
  uv run --package operator-dashboard python -m operator_dashboard.main

uv run --package operator-dashboard pytest apps/operator-dashboard -q
```

The query tests use Docker. In a browser at `http://127.0.0.1:8080`, sign in
with a user from the JSON file. Submit a draft, retry the same draft, open its
instruction details, then follow a plant link to inspect minute-level output
and the compliance measurement buckets. Use seeded telemetry and command
history to exercise the chart and plant links.

## Kubernetes access

The chart mounts the dashboard user file and its own signing secret from the
platform Secret. Store the matching key in instruction-api’s key map as
`dashboard`. Access the ClusterIP Service through a local port-forward:

```sh
kubectl -n jammy-exp port-forward svc/jammy-platform-operator-dashboard 8080:8080
```

Open `http://127.0.0.1:8080` and sign in with the dashboard credentials.

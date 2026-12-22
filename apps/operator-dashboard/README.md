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
| `ALLOCATION_STATE_MAX_AGE` | `900s` | Maximum age for current output. Use the dispatcher’s setting. |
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
  go run ./apps/instruction-api
```

Set `DATABASE_URL` and `HMAC_KEYS_FILE` for that process. With `DATABASE_URL`,
`DASHBOARD_USERS_FILE`, and `DASHBOARD_HMAC_SECRET_FILE` set in the dashboard
shell, run from the repository root:

```sh
SITE_ID=local INSTRUCTION_API_URL=http://127.0.0.1:18080 \
  go run ./apps/operator-dashboard

go test -race ./apps/operator-dashboard
```

The query and failover tests use Docker. In a browser at `http://127.0.0.1:8080`, sign in
with a user from the JSON file. Submit a draft, retry the same draft, open its
instruction details, then follow a plant link to inspect minute-level output
and the compliance measurement buckets. Use seeded telemetry and command
history to exercise the chart and plant links.

## Kubernetes access

The chart mounts the dashboard user file and its own signing secret from the
platform Secret. Store the matching key in instruction-api’s key map as
`dashboard`. Access the ClusterIP Service through a local port-forward:

```sh
kubectl -n jammy port-forward svc/jammy-platform-operator-dashboard 8080:8080
```

Open `http://127.0.0.1:8080` and sign in with the dashboard credentials.

지시 제출에는 overview 응답의 `X-Jammy-As-Of`를 `basis_as_of`로 전달한다.
서버는 현재 계량을 다시 확인하고 근거 시각의 허용 범위와
`now < valid_until <= now + 900s`를 서명 전에 검사한다.
조회가 실패하거나 필요한 계량이 오래됐으면 제출은 HTTP 422를 반환한다.

`/api/overview`, `/api/instructions`, `/api/ranking`, `/api/anomalies`의 query 없는
응답은 인증 뒤 pod마다 5초 동안 cache하며, 동시 요청은 DB query 하나를 공유한다.
화면은 30초마다 갱신하고 숨은 탭에서는 멈춘다.

### AWS proxy

Set `DASHBOARD_READ_URL` to the private edge HTTP origin and
`DASHBOARD_SNAPSHOT_PREFIX` to the S3 URI of the snapshot prefix.
Proxy mode serves readiness at `/healthz` on port 8080 and requires no database.
Configure `DASHBOARD_USERS_FILE` with a local path or
`secretsmanager://jammy/dashboard-users`. The user credentials must match the
upstream dashboard accounts.

The proxy starts in read-only mode. After verifying reads and fallback, set
`DASHBOARD_PROXY_WRITE_ENABLED=true`, `DASHBOARD_PUBLIC_ORIGIN` to the exact HTTPS
viewer origin, `INSTRUCTION_API_URL` to the private router origin, and
`DASHBOARD_HMAC_SECRET=secretsmanager://jammy/dashboard-hmac`.
Use the same signing secret that the on-premises instruction API accepts.
Disable the write flag to return the proxy to read-only mode.

A 5xx response from one edge goes straight to the snapshot fallback. The proxy
tries the next edge only after a connection failure or a timeout.

A submission with `routing_keys` needs `X-Jammy-Target-As-Of` from the upstream
dashboard. The upstream sends it for `GET /api/overview?routing_key=...` only when
every listed asset has a fresh measurement. Update the upstream dashboard before
you enable writes. The snapshot holds no per-asset evidence, so the proxy rejects
a routed submission with HTTP 422 while it serves the fallback.

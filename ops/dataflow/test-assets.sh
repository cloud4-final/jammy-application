#!/usr/bin/env bash
# Rehearse the test-plant assets SQL and its revert on a throwaway PostgreSQL (port 5433).
set -euo pipefail
cd "$(dirname "$0")/../.."
NAME=t14-pg
PORT=5433
if (echo >/dev/tcp/127.0.0.1/${PORT}) 2>/dev/null; then
  echo "ERROR port ${PORT} is in use; abort" >&2
  exit 1
fi
cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT
docker run -d --name "$NAME" -e POSTGRES_PASSWORD=t14pass -e POSTGRES_DB=jammy \
  -p "127.0.0.1:${PORT}:5432" postgres:17.12-trixie >/dev/null
for _ in $(seq 1 60); do
  if docker exec "$NAME" pg_isready -U postgres -d jammy >/dev/null 2>&1; then break; fi
  sleep 1
done
docker exec "$NAME" pg_isready -U postgres -d jammy >/dev/null
sql() { docker exec -i "$NAME" psql -U postgres -d jammy -X -At -v ON_ERROR_STOP=1 "$@"; }
for f in contracts/db/migrations/*.up.sql; do
  sql <"$f" >/dev/null
done
count() { sql -c "select count(*) from jammy.assets where tenant_id='tenant-test'"; }
sql <ops/dataflow/assets-test-plants.sql >/dev/null
[ "$(count)" = "3" ] || { echo "FAIL insert: want 3 rows" >&2; exit 1; }
[ "$(sql -c "select sum(capacity_kw) from jammy.assets where tenant_id='tenant-test'")" = "60.000" ] \
  || { echo "FAIL capacity sum: want 60.000" >&2; exit 1; }
sql <ops/dataflow/assets-test-plants.sql >/dev/null
[ "$(count)" = "3" ] || { echo "FAIL idempotent: want 3 rows after second run" >&2; exit 1; }
sql <ops/dataflow/assets-test-plants-revert.sql >/dev/null
[ "$(count)" = "0" ] || { echo "FAIL revert: want 0 rows" >&2; exit 1; }
echo "OK assets insert/idempotent/revert"

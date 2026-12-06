#!/usr/bin/env bash

DR_SITE_A=${DR_SITE_A:-jammy-a}
DR_SITE_B=${DR_SITE_B:-jammy-b}
DR_HOLDER_A=${DR_HOLDER_A:-A}
DR_HOLDER_B=${DR_HOLDER_B:-B}
DR_A_LEASE_MODE=${DR_A_LEASE_MODE:-dynamodb}
DR_IMAGE_TAG=${DR_IMAGE_TAG:-local}
DR_DDB_ENDPOINT=${DR_DDB_ENDPOINT:-http://127.0.0.1:18000}
DR_LEASE_TABLE=${DR_LEASE_TABLE:-jammy-lease}
DR_EVIDENCE_DIR=${DR_EVIDENCE_DIR:-${RUN:-}}
DR_REPO_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../../.." && pwd)
DR_A_REPLICAS_FILE=${DR_A_REPLICAS_FILE:-${DR_EVIDENCE_DIR:+$DR_EVIDENCE_DIR/a-replicas.tsv}}
HELM=${HELM:-$HOME/.cache/jammy-tools/bin/helm}

dr_dc() {
  docker compose -f "$DR_REPO_ROOT/ops/dr/drill/compose.yml" -p jammy-drill "$@"
}

dr_lease() {
  AWS_ACCESS_KEY_ID=jammy AWS_SECRET_ACCESS_KEY=jammy \
    uv run --no-project --python 3.14.10 --with boto3==1.43.127 \
    "$DR_REPO_ROOT/ops/dr/lease.py" \
    --endpoint "${DR_DDB_ENDPOINT:-}" \
    --table "$DR_LEASE_TABLE" "$@"
}

dr_psql_a() {
  dr_dc exec -T pg-a psql -U jammy -d jammy -XAt -F'|' -v ON_ERROR_STOP=1 -c "$1"
}

dr_psql_b() {
  dr_dc exec -T pg-b psql -U jammy -d jammy -XAt -F'|' -v ON_ERROR_STOP=1 -c "$1"
}

dr_preflight_b() {
  local running
  running=$(dr_dc ps --status running --services) || return 1
  printf '%s\n' "$running" | grep -Fxq api-b && printf '%s\n' "$running" | grep -Fxq pg-b
}

dr_dispatcher_b() {
  case "${1:-}" in
    1) dr_dc --profile active up -d --no-deps dispatcher-b ;;
    0) dr_dc stop dispatcher-b ;;
    *) return 2 ;;
  esac
}

dr_dispatcher_a() {
  case "${1:-}" in
    0) dr_dc stop dispatcher-a ;;
    1) dr_dc start dispatcher-a ;;
    *) return 2 ;;
  esac
}

dr_has_s3_secret() {
  local mode
  mode=$(cat "${RUN:?RUN must name the drill directory}/s3-mode" 2>/dev/null || printf present)
  [[ "$mode" == present ]]
}

dr_activate_b() {
  local mode=activate
  [[ "${1:-}" != no-s3 ]] || mode="activate no-s3"
  mkdir -p "${RUN:?RUN must name the drill directory}"
  printf '%s\n' "$mode" >> "$RUN/activate.log"
}

dr_standby_b() {
  mkdir -p "${RUN:?RUN must name the drill directory}"
  printf '%s\n' standby >> "$RUN/activate.log"
}

dr_stop_a_apps() {
  dr_dc stop api-a ingest-a1 ingest-a2
}

dr_start_a_apps() {
  dr_dc start api-a ingest-a1 ingest-a2
}

dr_a_apps_stopped() {
  local service container running
  for service in api-a ingest-a1 ingest-a2; do
    container=$(dr_dc ps -q "$service") || return 1
    [[ -n "$container" ]] || return 1
    running=$(docker inspect -f '{{.State.Running}}' "$container") || return 1
    [[ "$running" == false ]] || return 1
  done
}

dr_a_replicas_known() {
  return 0
}

dr_a_replicas_ready() {
  return 0
}

dr_stop_pg_a() {
  dr_dc stop pg-a
}

dr_start_pg_a() {
  dr_dc start pg-a
}

dr_stop_pg_b() {
  dr_dc stop pg-b
}

dr_start_pg_b() {
  dr_dc start pg-b
}

dr_pg_b_stopped() {
  local running
  running=$(docker inspect -f '{{.State.Running}}' jammy-drill-pg-b-1) || return 1
  [[ "$running" == false ]] && ! dr_dc exec -T pg-b pg_isready -h pg-b >/dev/null 2>&1
}

dr_rewind_b() {
  dr_dc stop pg-b || return $?
  dr_dc run --rm --no-deps -u postgres --entrypoint pg_rewind pg-b \
    -D /var/lib/postgresql/data/pgdata \
    --source-server='host=pg-a user=jammy password=jammy dbname=jammy' -R
}

dr_rewind_a() {
  dr_dc stop pg-a || return $?
  dr_dc run --rm --no-deps -u postgres --entrypoint pg_rewind pg-a \
    -D /var/lib/postgresql/data/pgdata \
    --source-server='host=pg-b user=jammy password=jammy dbname=jammy' -R
}

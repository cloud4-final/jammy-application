#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../.." && pwd)
cd "$REPO_ROOT"

export PATH="$HOME/.cache/jammy-tools/t07bin:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH"
HELM=$HOME/.cache/jammy-tools/bin/helm
DC=(docker compose -f ops/dr/drill/compose.yml -p jammy-drill)
A_API=http://127.0.0.1:18080
B_API=http://127.0.0.1:28080
SQS=http://127.0.0.1:19324
DRILL_HMAC_SECRET=drill-secret
DR_FENCE_TIMEOUT=30
DR_LAG_TIMEOUT=30
DR_STREAM_TIMEOUT=60
RAW_ROOT=${JAMMY_DRILL_RAW_ROOT:-/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/drill}
LOADGEN_CONTEXT=${JAMMY_FINAL_PROJECT_ROOT:-/Users/yang/orca/projects/Final-Project}
LOADGEN_IMAGE=jammy-perf-loadgen:task11
PROJECT_NETWORK=jammy-drill_default

usage() {
  cat <<'EOF'
Usage: ops/dr/drill-isolated.sh <up|a-to-b|rejoin|b-to-a|epoch-reset|preempt|down> [--run-dir DIR]
EOF
}

fail() {
  local code=$1
  shift
  printf 'ERROR: %s\n' "$*" >&2
  return "$code"
}

if (($# == 0)); then
  usage >&2
  exit 2
fi
COMMAND=$1
shift
case "$COMMAND" in
  up|a-to-b|rejoin|b-to-a|epoch-reset|preempt|down) ;;
  *) usage >&2; exit 2 ;;
esac
RUN_ARG=
while (($#)); do
  case "$1" in
    --run-dir)
      (($# >= 2)) || { usage >&2; exit 2; }
      RUN_ARG=$2
      shift 2
      ;;
    *) usage >&2; exit 2 ;;
  esac
done

if [[ "$COMMAND" == up ]]; then
  if [[ -n "$RUN_ARG" ]]; then
    RUN=$RUN_ARG
    [[ "$RUN" = /* ]] || RUN="$REPO_ROOT/$RUN"
    RUN_ID=$(basename -- "$RUN")
  else
    RUN_ID=$(date +%Y%m%d-%H%M%S)
    RUN="$RAW_ROOT/$RUN_ID"
  fi
  mkdir -p "$(dirname -- "$RUN")"
  mkdir -p "$RUN"
  mkdir -p "$RAW_ROOT"
  if [[ -e "$RAW_ROOT/current" && ! -L "$RAW_ROOT/current" ]]; then
    fail 5 "$RAW_ROOT/current exists and is not a symlink"
    exit 5
  fi
  [[ ! -L "$RAW_ROOT/current" ]] || rm -f "$RAW_ROOT/current"
  ln -s "$RUN" "$RAW_ROOT/current"
else
  if [[ -n "$RUN_ARG" ]]; then
    RUN=$RUN_ARG
    [[ "$RUN" = /* ]] || RUN="$REPO_ROOT/$RUN"
  else
    RUN="$RAW_ROOT/current"
  fi
  [[ -d "$RUN" ]] || { fail 5 "run directory is missing: $RUN"; exit 5; }
  RUN=$(cd -- "$RUN" && pwd)
  RUN_ID=$(basename -- "$RUN")
fi

if [[ -z "${DR_IMAGE_TAG:-}" ]]; then
  if [[ -s "$RUN/image-tag" ]]; then
    DR_IMAGE_TAG=$(<"$RUN/image-tag")
  else
    DR_IMAGE_TAG="0.1.0-$(git rev-parse --short=7 HEAD)"
  fi
fi

export RUN RUN_ID DR_IMAGE_TAG DRILL_HMAC_SECRET DR_FENCE_TIMEOUT DR_LAG_TIMEOUT DR_STREAM_TIMEOUT
export DR_EVIDENCE_DIR="$RUN"
export DR_A_LEASE_MODE=dynamodb
export DR_DDB_ENDPOINT=http://127.0.0.1:18000
export DR_LEASE_TABLE=jammy-lease
export HELM

# shellcheck source=ops/dr/env/compose.sh
source "$REPO_ROOT/ops/dr/env/compose.sh"

run_client() {
  uv run --no-project --python 3.14.10 --with boto3==1.43.127 \
    ops/dr/drill/client.py "$@"
}

run_measure() {
  uv run --no-project --python 3.14.10 ops/dr/drill/measure.py "$@"
}

compose() {
  "${DC[@]}" "$@"
}

check_ports() {
  local port
  for port in 5433 5434 14222 18222 14223 18223 18000 19324 18333 18080 28080; do
    if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
      fail 3 "port $port is already listening; stop and ask the lead before continuing"
      return 3
    fi
  done
}

check_no_competing_projects() {
  local projects clusters
  projects=$(docker compose ls --quiet) || return 3
  if printf '%s\n' "$projects" | grep -Fxv jammy-drill | grep -q .; then
    fail 3 "another Docker Compose project is running; stop and ask the lead"
    return 3
  fi
  if docker ps -aq --filter name='^jammy-drill-loadgen$' | grep -q .; then
    fail 3 "jammy-drill-loadgen already exists; run down and ask the lead if it is unexpected"
    return 3
  fi
  if command -v k3d >/dev/null 2>&1; then
    clusters=$(k3d cluster list 2>/dev/null | awk 'NR > 1 && NF > 0 { print $1 }') || return 3
    if [[ -n "$clusters" ]]; then
      fail 3 "a k3d cluster is running; stop and ask the lead"
      return 3
    fi
  fi
}

run_id_json() {
  uv run --no-project --python 3.14.10 python - "$@"
}

start_client() {
  local pid
  rm -f "$RUN/client.stop"
  uv run --no-project --python 3.14.10 --with boto3==1.43.127 \
    ops/dr/drill/client.py run --endpoints "$A_API,$B_API" --interval 3 \
    --log "$RUN/client.jsonl" --stop-file "$RUN/client.stop" --run-id "$RUN_ID" \
    >"$RUN/client.stdout" 2>&1 &
  pid=$!
  printf '%s\n' "$pid" >> "$RUN/pids"
  CLIENT_PID=$pid
}

forget_pid() {
  local pid=$1
  [[ -f "$RUN/pids" ]] || return 0
  run_id_json "$RUN/pids" "$pid" <<'PY'
from pathlib import Path
import sys

path = Path(sys.argv[1])
remove = sys.argv[2]
lines = path.read_text(encoding="utf-8").splitlines()
path.write_text("".join(f"{line}\n" for line in lines if line != remove), encoding="utf-8")
PY
}

stop_client() {
  local status=0
  [[ -n "${CLIENT_PID:-}" ]] || return 0
  touch "$RUN/client.stop"
  if wait "$CLIENT_PID"; then
    status=0
  else
    status=$?
  fi
  forget_pid "$CLIENT_PID"
  unset CLIENT_PID
  return "$status"
}

start_loadgen() {
  local name=${1:-jammy-drill-loadgen} rate
  rate=$(cat "$RUN/wire-mb-s.txt")
  docker run -d --name jammy-drill-loadgen --network "$PROJECT_NETWORK" "$LOADGEN_IMAGE" \
    --summary - --targets http://ingest-a1:8080,http://ingest-a2:8080 --wire-mb-s "$rate" \
    --warmup 15s --duration 600s --grace 15s > "$RUN/$name.cid"
}

stop_loadgen() {
  local output=${1:-loadgen-phase.log}
  if docker ps -aq --filter name='^jammy-drill-loadgen$' | grep -q .; then
    docker logs jammy-drill-loadgen > "$RUN/$output" 2>&1 || true
    docker rm -f jammy-drill-loadgen >/dev/null
  fi
}

last_ack_id() {
  run_id_json "$RUN/client.jsonl" "$1" <<'PY'
import json
import sys

path, endpoint = sys.argv[1:]
last = ""
with open(path, encoding="utf-8") as stream:
    for line in stream:
        event = json.loads(line)
        if event.get("ev") == "ack" and event.get("endpoint") == endpoint:
            last = event["id"]
if not last:
    raise SystemExit("no acknowledged instruction for endpoint " + endpoint)
print(last)
PY
}

parse_takeover() {
  local phase=$1
  run_id_json "$RUN/$phase.log" "$RUN/$phase.env" <<'PY'
from pathlib import Path
import re
import sys

log_path, env_path = map(Path, sys.argv[1:])
text = log_path.read_text(encoding="utf-8")
matches = re.findall(r"TAKEOVER at=([0-9]+(?:\.[0-9]+)?) db=([0-9]+(?:\.[0-9]+)?) epoch=([0-9]+)", text)
if not matches:
    raise SystemExit("TAKEOVER line not found in " + str(log_path))
at, db, epoch = matches[-1]
env_path.write_text(f"T_TAKEOVER={at}\nT_DB={db}\nEPOCH={epoch}\n", encoding="utf-8")
PY
}

read_phase_env() {
  local phase=$1 key value
  while IFS='=' read -r key value; do
    case "$key" in
      T_FAIL) T_FAIL=$value ;;
      T_TAKEOVER) T_TAKEOVER=$value ;;
      T_DB) T_DB=$value ;;
      EPOCH) EPOCH=$value ;;
    esac
  done < "$RUN/$phase.env"
}

record_fail_time() {
  uv run --no-project --python 3.14.10 python -c 'import time; print(time.time())'
}

read_ids_from_db() {
  local service=$1 destination=$2
  compose exec -T "$service" psql -U jammy -d jammy -XAtc \
    'select instruction_id from jammy.instructions order by instruction_id' > "$destination"
}

wait_sqs_empty() {
  local output=$1
  uv run --no-project --python 3.14.10 --with boto3==1.43.127 python - "$SQS" <<'PY' > "$output"
import json
import sys
import time

import boto3

endpoint = sys.argv[1]
queue_url = endpoint.rstrip("/") + "/000000000000/jammy-instructions"
client = boto3.client(
    "sqs",
    endpoint_url=endpoint,
    region_name="ap-northeast-2",
    aws_access_key_id="jammy",
    aws_secret_access_key="jammy",
)
deadline = time.monotonic() + 120
attributes = [
    "ApproximateNumberOfMessages",
    "ApproximateNumberOfMessagesNotVisible",
    "ApproximateNumberOfMessagesDelayed",
]
while time.monotonic() < deadline:
    current = client.get_queue_attributes(QueueUrl=queue_url, AttributeNames=attributes)["Attributes"]
    if all(int(current.get(name, "0")) == 0 for name in attributes):
        print(json.dumps(current, sort_keys=True))
        break
    time.sleep(1)
else:
    raise SystemExit("SQS queue did not drain within 120 seconds")
PY
}

run_report() {
  local phase=$1 old=$2 new=$3 fail_time=$4 takeover_time=$5 old_rows=$6 ids_file=$7
  local status=0
  if run_measure report --log "$RUN/client.jsonl" --sqs-ids "$RUN/sqs-ids.txt" \
    --db-ids "$ids_file" --t-fail "$fail_time" --t-takeover "$takeover_time" \
    --old "$old" --new "$new" --old-db-rows "$old_rows" > "$RUN/$phase.json"; then
    status=0
  else
    status=$?
  fi
  cat "$RUN/$phase.json"
  [[ $status -eq 0 ]] || return "$status"
}

verify_status() {
  local actual=$1 expected=$2 label=$3
  [[ "$actual" == "$expected" ]] || fail 4 "$label returned $actual, expected $expected"
}

check_external_loadgen() {
  if [[ ! -f "$LOADGEN_CONTEXT/loadtest/perf/loadgen/Dockerfile" ]]; then
    fail 5 "loadgen Dockerfile not found at $LOADGEN_CONTEXT/loadtest/perf/loadgen/Dockerfile; set JAMMY_FINAL_PROJECT_ROOT to the Final-Project checkout"
    return 5
  fi
}

parse_loadgen_rate() {
  run_id_json "$1" <<'PY'
import json
import sys

path = sys.argv[1]
summary = None
with open(path, encoding="utf-8") as stream:
    for line in stream:
        if line.startswith("PERF_SUMMARY "):
            summary = json.loads(line.split(" ", 1)[1])
if summary is None:
    raise SystemExit("PERF_SUMMARY line missing")
print(summary["achieved_MB_s"])
PY
}

up() {
  local images count rate available_bytes available_gib threshold_bytes fallback_reason
  local -a loadgen_args=(--summary - --targets 'http://ingest-a1:8080,http://ingest-a2:8080' --warmup 5s --duration 60s --grace 15s)
  check_ports || return $?
  docker info >/dev/null || { fail 3 "docker info failed"; return 3; }
  check_no_competing_projects || return $?
  check_external_loadgen || return $?

  mkdir -p "$RUN"
  if [[ ! -f "$RUN/hmac-keys.json" ]]; then
    printf '{"drill":"drill-secret","dashboard":"drill-dashboard-secret"}\n' > "$RUN/hmac-keys.json"
  fi
  chmod 600 "$RUN/hmac-keys.json"
  printf 'present\n' > "$RUN/s3-mode"
  : > "$RUN/sqs-ids.txt"
  export RUN DR_IMAGE_TAG

  compose --profile build --profile active build
  printf '%s\n' "$DR_IMAGE_TAG" > "$RUN/image-tag"
  images=$(docker image ls --format '{{.Repository}}:{{.Tag}}' | grep '^ghcr.io/cloud4-final/jammy-application/' || true)
  count=$(printf '%s\n' "$images" | grep -c ":$DR_IMAGE_TAG$" || true)
  [[ "$count" -eq 9 ]] || { fail 5 "expected 9 drill application images tagged $DR_IMAGE_TAG, found $count"; return 5; }

  compose up --wait pg-a nats-a nats-b dynamodb-local elasticmq seaweedfs
  compose run --rm migrate
  compose up --wait pg-b

  docker run --rm --network "$PROJECT_NETWORK" -e LEASE_TABLE=jammy-lease \
    -v "$REPO_ROOT/deploy/compose/aws:/aws:ro" python:3.14.10-slim \
    sh -c 'pip install -q boto3==1.43.127 && python /aws/init_aws.py init' > "$RUN/aws-init.log" 2>&1
  compose up -d --wait ingest-a1 ingest-a2
  local stream
  for stream in raw-a1 raw-a2; do
    docker run --rm --network "$PROJECT_NETWORK" natsio/nats-box:latest \
      nats -s nats://nats-a:4222 stream info "$stream" --json > "$RUN/$stream-before.json"
    docker run --rm --network "$PROJECT_NETWORK" natsio/nats-box:latest \
      nats -s nats://nats-a:4222 stream edit "$stream" --discard=old -f
    docker run --rm --network "$PROJECT_NETWORK" natsio/nats-box:latest \
      nats -s nats://nats-a:4222 stream info "$stream" --json > "$RUN/$stream-after.json"
    run_id_json "$RUN/$stream-after.json" <<'PY'
import json
import sys
value = json.load(open(sys.argv[1], encoding="utf-8"))
if value.get("config", {}).get("discard") != "old":
    raise SystemExit("stream discard policy is not old")
PY
  done

  dr_lease takeover --holder A > "$RUN/lease-init.json"
  run_id_json "$RUN/lease-init.json" <<'PY'
import json
import sys
if json.load(open(sys.argv[1], encoding="utf-8")).get("epoch") != 1:
    raise SystemExit("expected initial lease epoch 1")
PY
  compose up -d --wait api-a dispatcher-a plantsim-a ingest-a1 ingest-a2 api-b plantsim-b
  wait_for_fence_a
  local probe_id post_a post_b get_b ready deadline
  probe_id="drill-$RUN_ID-up-probe"
  post_a=$(run_client post --endpoint "$A_API" --id "$probe_id")
  post_b=$(run_client post --endpoint "$B_API" --id "drill-$RUN_ID-up-b-probe")
  verify_status "${post_a%% *}" 202 "A probe POST"
  verify_status "${post_b%% *}" 503 "B standby POST"

  deadline=$((SECONDS + 60))
  while ((SECONDS < deadline)); do
    ready=$(compose exec -T pg-b psql -U jammy -d jammy -XAtc \
      "SELECT pg_is_in_recovery() AND EXISTS(SELECT 1 FROM jammy.instructions WHERE instruction_id='$probe_id')" \
      2>/dev/null || true)
    [[ "$ready" == t ]] && break
    sleep 1
  done
  [[ "$ready" == t ]] || { fail 4 "pg-b did not enter recovery and show the A probe within 60s"; return 4; }

  get_b=$(run_client get --endpoint "$B_API" --id "$probe_id")
  verify_status "$get_b" 200 "B replicated GET"

  printf 'missing\n' > "$RUN/s3-mode"
  local s3_status=0
  if ops/dr/promote-b.sh --env ops/dr/env/compose.sh > "$RUN/s3-refusal.log" 2>&1; then
    s3_status=0
  else
    s3_status=$?
  fi
  if [[ $s3_status -ne 12 ]] || ! grep -Fq 'ERROR s3-secret-missing' "$RUN/s3-refusal.log" \
    || ! grep -Fq -- '--allow-no-s3' "$RUN/s3-refusal.log"; then
    fail 4 "S3 missing-secret path did not refuse promotion with exit 12"
    return 4
  fi
  local lease_json in_recovery
  lease_json=$(dr_lease get)
  in_recovery=$(compose exec -T pg-b psql -U jammy -d jammy -XAtc 'select pg_is_in_recovery()')
  [[ "$in_recovery" == t ]] || { fail 4 "pg-b left recovery after S3 refusal"; return 4; }
  run_id_json "$RUN/lease-init.json" "$lease_json" <<'PY'
import json
import sys
initial = json.load(open(sys.argv[1], encoding="utf-8"))
current = json.loads(sys.argv[2])
if current.get("holder") != "A" or current.get("epoch") != initial.get("epoch"):
    raise SystemExit("S3 refusal changed the lease")
PY
  [[ ! -e "$RUN/activate.log" ]] || { fail 4 "S3 refusal activated site B"; return 4; }
  printf 'present\n' > "$RUN/s3-mode"
  printf 'S3_REFUSAL_OK\n' > "$RUN/s3-refusal.status"

  docker build -f "$LOADGEN_CONTEXT/loadtest/perf/loadgen/Dockerfile" \
    -t "$LOADGEN_IMAGE" --build-arg TARGETOS=linux --build-arg TARGETARCH=arm64 \
    "$LOADGEN_CONTEXT" > "$RUN/loadgen-build.log" 2>&1
  docker run --rm --name jammy-drill-loadgen --network "$PROJECT_NETWORK" "$LOADGEN_IMAGE" \
    "${loadgen_args[@]}" --wire-mb-s 20 > "$RUN/loadgen-20mb.log" 2>&1
  rate=$(parse_loadgen_rate "$RUN/loadgen-20mb.log")
  docker system df > "$RUN/docker-system-df.txt"
  available_bytes=$(df -Pk "$HOME" | awk 'NR == 2 { print $4 * 1024 }')
  available_gib=$(awk -v bytes="$available_bytes" 'BEGIN { printf "%.2f", bytes / (1024 * 1024 * 1024) }')
  threshold_bytes=$((20 * 1000 * 1000 * 1000))
  printf 'host free (proxy for Docker disk)=%s GiB; docker system df saved to docker-system-df.txt\n' \
    "$available_gib" > "$RUN/disk-space-check.txt"
  fallback_reason=
  if awk -v rate="$rate" 'BEGIN { exit !(rate < 36) }'; then
    fallback_reason="achieved_MB_s=$rate below 36"
  fi
  if [[ "$available_bytes" -lt "$threshold_bytes" ]]; then
    fallback_reason="${fallback_reason:+$fallback_reason; }host free (proxy for Docker disk) below 20 GB"
  fi
  if [[ -n "$fallback_reason" ]]; then
    docker run --rm --name jammy-drill-loadgen --network "$PROJECT_NETWORK" "$LOADGEN_IMAGE" \
      --summary - --targets http://ingest-a1:8080,http://ingest-a2:8080 \
      --warmup 5s --duration 60s --grace 15s --wire-mb-s 5 > "$RUN/loadgen-5mb.log" 2>&1
    rate=$(parse_loadgen_rate "$RUN/loadgen-5mb.log")
    printf '5\n' > "$RUN/wire-mb-s.txt"
    printf 'fallback: %s; host free (proxy for Docker disk)=%s GiB; Mac 8 CPU / 7.6 GiB limit\n' \
      "$fallback_reason" "$available_gib" > "$RUN/loadgen-fallback.txt"
  else
    printf '20\n' > "$RUN/wire-mb-s.txt"
  fi
  printf 'achieved_MB_s=%s\nhost_free_proxy_GiB=%s\n' "$rate" "$available_gib" > "$RUN/loadgen-rate.txt"
  printf 'UP_OK run=%s\n' "$RUN_ID"
}

wait_for_fence_a() {
  local start=$SECONDS result
  while ((SECONDS - start < DR_FENCE_TIMEOUT)); do
    result=$(dr_psql_a "/* dr:fence_released */ SELECT EXISTS(SELECT 1 FROM jammy.site_lease_state WHERE site_id='jammy-a' AND holder AND NOT fenced AND renewed_at > clock_timestamp() - interval '10 seconds')" 2>/dev/null || true)
    [[ "$result" == t ]] && return 0
    sleep 1
  done
  fail 4 "site A lease fence was not released within ${DR_FENCE_TIMEOUT}s"
  return 4
}

a_to_b() {
  local t_fail status sqs_count
  start_loadgen loadgen-a-to-b
  start_client
  sleep 60
  t_fail=$(record_fail_time)
  compose stop pg-a nats-a
  run_client sqs-send --endpoint "$SQS" --count 5 --prefix "sqs-$RUN_ID-a2b" --out "$RUN/sqs-ids.txt"
  if ops/dr/promote-b.sh --env ops/dr/env/compose.sh 2>&1 | tee "$RUN/a-to-b.log"; then
    status=0
  else
    status=$?
  fi
  if [[ $status -ne 0 ]]; then
    stop_client || true
    return "$status"
  fi
  parse_takeover a-to-b
  read_phase_env a-to-b
  [[ "$EPOCH" == 2 ]] || { fail 4 "A-to-B takeover epoch was $EPOCH, expected 2"; return 4; }
  sleep 30
  stop_client
  wait_sqs_empty "$RUN/a-to-b-sqs-drained.json"
  stop_loadgen loadgen-a-to-b.log
  read_ids_from_db pg-b "$RUN/db-ids.txt"
  sqs_count=$(compose exec -T pg-b psql -U jammy -d jammy -XAtc \
    "SELECT count(*) FROM jammy.instructions WHERE source='sqs' AND instruction_id LIKE 'sqs-$RUN_ID-a2b-%'")
  [[ "$sqs_count" == 5 ]] || { fail 4 "A-to-B stored $sqs_count of 5 SQS instructions"; return 4; }
  printf 'T_FAIL=%s\nT_TAKEOVER=%s\nT_DB=%s\nEPOCH=%s\n' "$t_fail" "$T_TAKEOVER" "$T_DB" "$EPOCH" > "$RUN/a-to-b.env"
  run_report a-to-b "$A_API" "$B_API" "$t_fail" "$T_TAKEOVER" 0 "$RUN/db-ids.txt"
}

rejoin() {
  local t_fail t_takeover t_db successful_id post_result get_status old_rows sql recovered
  read_phase_env a-to-b
  t_fail=$T_FAIL
  t_takeover=$T_TAKEOVER
  t_db=$T_DB
  start_client
  compose start pg-a nats-a
  sleep 15
  post_result=$(run_client post --endpoint "$A_API" --id "drill-$RUN_ID-probe-a")
  verify_status "${post_result%% *}" 503 "old A POST after return"
  successful_id=$(last_ack_id "$B_API")
  get_status=$(run_client get --endpoint "$A_API" --id "$successful_id")
  verify_status "$get_status" 200 "old A replicated GET"
  sql="SELECT (SELECT count(*) FROM jammy.instructions WHERE received_at >= to_timestamp($t_db)) + (SELECT count(*) FROM jammy.commands WHERE sent_at >= to_timestamp($t_db))"
  old_rows=$(compose exec -T pg-a psql -U jammy -d jammy -XAtc "$sql")
  [[ "$old_rows" == 0 ]] || { fail 4 "old A has $old_rows post-takeover rows"; return 4; }
  if ops/dr/demote-a.sh --env ops/dr/env/compose.sh rejoin 2>&1 | tee "$RUN/rejoin.log"; then
    :
  else
    return $?
  fi
  grep -Fq REJOINED "$RUN/rejoin.log" || { fail 4 "rejoin completion marker missing"; return 4; }
  recovered=$(dr_psql_a "/* dr:standby_streaming */ SELECT pg_is_in_recovery() AND EXISTS(SELECT 1 FROM pg_stat_wal_receiver WHERE status='streaming')")
  [[ "$recovered" == t ]] || { fail 4 "A is not a streaming standby after rejoin"; return 4; }
  if compose exec -T pg-a psql -U jammy -d jammy -v ON_ERROR_STOP=1 \
    -c "INSERT INTO jammy.leader_generation VALUES ('drill',1,'x')" > "$RUN/rejoin-readonly.log" 2>&1; then
    fail 4 "rejoined A accepted a write"
    return 4
  fi
  grep -Fq 'cannot execute INSERT in a read-only transaction' "$RUN/rejoin-readonly.log" \
    || { fail 4 "A write failed for an unexpected reason"; return 4; }
  post_result=$(run_client post --endpoint "$A_API" --id "drill-$RUN_ID-probe-a-after-rejoin")
  verify_status "${post_result%% *}" 503 "rejoined A POST"
  stop_client
  read_ids_from_db pg-b "$RUN/db-ids.txt"
  run_report rejoin "$A_API" "$B_API" "$t_fail" "$t_takeover" "$old_rows" "$RUN/db-ids.txt"
  printf 'old_db_rows=%s\n' "$old_rows" > "$RUN/rejoin.env"
}

b_to_a() {
  local t_fail post_result recovered rows status sqs_count
  start_loadgen loadgen-b-to-a
  start_client
  sleep 60
  t_fail=$(record_fail_time)
  run_client sqs-send --endpoint "$SQS" --count 5 --prefix "sqs-$RUN_ID-b2a" --out "$RUN/sqs-ids.txt"
  if DR_EVIDENCE_DIR="$RUN" ops/dr/demote-a.sh --env ops/dr/env/compose.sh failback 2>&1 | tee "$RUN/b-to-a.log"; then
    :
  else
    status=$?
    stop_client || true
    return "$status"
  fi
  parse_takeover b-to-a
  read_phase_env b-to-a
  printf 'T_FAIL=%s\nT_TAKEOVER=%s\nT_DB=%s\nEPOCH=%s\n' \
    "$t_fail" "$T_TAKEOVER" "$T_DB" "$EPOCH" > "$RUN/b-to-a.env"
  [[ "$EPOCH" == 3 ]] || { fail 4 "B-to-A takeover epoch was $EPOCH, expected 3"; return 4; }
  sleep 30
  stop_client
  wait_sqs_empty "$RUN/b-to-a-sqs-drained.json"
  stop_loadgen loadgen-b-to-a.log
  read_ids_from_db pg-a "$RUN/db-ids.txt"
  sqs_count=$(compose exec -T pg-a psql -U jammy -d jammy -XAtc \
    "SELECT count(*) FROM jammy.instructions WHERE source='sqs' AND instruction_id LIKE 'sqs-$RUN_ID-b2a-%'")
  [[ "$sqs_count" == 5 ]] || { fail 4 "B-to-A stored $sqs_count of 5 SQS instructions"; return 4; }
  rows=$(cat "$RUN/old-writes-b.txt")
  run_report b-to-a "$B_API" "$A_API" "$t_fail" "$T_TAKEOVER" "$rows" "$RUN/db-ids.txt"
  recovered=$(dr_psql_b "/* dr:standby_streaming */ SELECT pg_is_in_recovery() AND EXISTS(SELECT 1 FROM pg_stat_wal_receiver WHERE status='streaming')")
  [[ "$recovered" == t ]] || { fail 4 "B is not a streaming standby after failback"; return 4; }
  post_result=$(run_client post --endpoint "$B_API" --id "drill-$RUN_ID-probe-b-after-failback")
  verify_status "${post_result%% *}" 503 "demoted B POST"
  local fence_released
  fence_released=$(dr_psql_a "/* dr:fence_released */ SELECT EXISTS(SELECT 1 FROM jammy.site_lease_state WHERE site_id='jammy-a' AND holder AND NOT fenced AND epoch=3 AND renewed_at > clock_timestamp() - interval '10 seconds')")
  [[ "$fence_released" == t ]] || { fail 4 "A fence row is not released at epoch 3 after failback"; return 4; }
}

epoch_reset() {
  local post_a post_b lease status fence_released
  compose stop dispatcher-a
  sleep 12
  post_b=$(run_client post --endpoint "$B_API" --id "drill-$RUN_ID-e1")
  post_a=$(run_client post --endpoint "$A_API" --id "drill-$RUN_ID-e2")
  verify_status "${post_b%% *}" 503 "epoch reset B preflight POST"
  verify_status "${post_a%% *}" 503 "epoch reset A preflight POST"
  dr_lease drill-recreate --holder A --epoch 1 > "$RUN/epoch-reset-recreate.json"
  if ops/dr/promote-b.sh --env ops/dr/env/compose.sh > "$RUN/epoch-reset-denied.log" 2>&1; then
    status=0
  else
    status=$?
  fi
  [[ $status -eq 20 ]] || { fail 4 "epoch misalignment promotion returned $status, expected 20"; return 4; }
  grep -Fq 'EPOCH MISALIGNED lease=2 pg_max=3' "$RUN/epoch-reset-denied.log" \
    || { fail 4 "epoch misalignment output was unexpected"; return 4; }
  [[ $(compose exec -T pg-b psql -U jammy -d jammy -XAtc 'select pg_is_in_recovery()') == t ]] \
    || { fail 4 "pg-b was promoted during the rejected epoch reset"; return 4; }
  if ops/dr/promote-b.sh --env ops/dr/env/compose.sh --realign > "$RUN/epoch-reset-realign.log" 2>&1; then
    :
  else
    return $?
  fi
  lease=$(dr_lease get)
  run_id_json "$lease" <<'PY'
import json
import sys
lease = json.loads(sys.argv[1])
if lease.get("holder") != "B" or lease.get("epoch") != 4:
    raise SystemExit("expected holder B at epoch 4")
PY
  fence_released=$(dr_psql_b "/* dr:fence_released */ SELECT EXISTS(SELECT 1 FROM jammy.site_lease_state WHERE site_id='jammy-b' AND holder AND NOT fenced AND epoch=4 AND renewed_at > clock_timestamp() - interval '10 seconds')")
  [[ "$fence_released" == t ]] || { fail 4 "B fence row is not released at epoch 4"; return 4; }
  post_b=$(run_client post --endpoint "$B_API" --id "drill-$RUN_ID-e3" --epoch 3)
  grep -Fq '409 https://jammy.dev/problems/stale_epoch' <<< "$post_b" \
    || { fail 4 "epoch 3 was not rejected as stale"; return 4; }
  post_b=$(run_client post --endpoint "$B_API" --id "drill-$RUN_ID-e4" --epoch 4)
  verify_status "${post_b%% *}" 202 "epoch 4 B POST"
  post_a=$(run_client post --endpoint "$A_API" --id "drill-$RUN_ID-e5")
  verify_status "${post_a%% *}" 503 "old A POST after epoch reset"
  down
  up
}

preempt() {
  preempt_setup
}

container_ip() {
  local service=$1 container
  container=$(compose ps -q "$service")
  [[ -n "$container" ]] || { fail 5 "compose service $service has no container"; return 5; }
  docker inspect -f '{{range $name, $network := .NetworkSettings.Networks}}{{if eq $name "jammy-drill_default"}}{{$network.IPAddress}}{{end}}{{end}}' "$container"
}

cpu_to_millicores() {
  local value=$1
  if [[ "$value" == *m ]]; then
    printf '%s\n' "${value%m}"
  else
    printf '%s\n' "$((value * 1000))"
  fi
}

wait_for_fake_airflow() {
  local deadline=$((SECONDS + 180)) desired available
  while ((SECONDS < deadline)); do
    desired=$(kubectl --kubeconfig "$RUN/kubeconfig" -n airflow-fake get deploy fake-airflow -o jsonpath='{.spec.replicas}' 2>/dev/null || true)
    available=$(kubectl --kubeconfig "$RUN/kubeconfig" -n airflow-fake get deploy fake-airflow -o jsonpath='{.status.availableReplicas}' 2>/dev/null || true)
    [[ -n "$available" ]] || available=0
    if [[ -n "$desired" && "$available" == "$desired" ]]; then
      return 0
    fi
    sleep 2
  done
  fail 4 "fake-airflow did not recover within 180 seconds"
  return 4
}

preempt_setup() {
  local pg_b_ip nats_b_ip seaweed_ip ddb_ip sqs_ip alloc_cpu alloc_cpu_m requested_cpu_m replicas
  local no_s3_status s3_warning pod_none preempted lease_now
  local -a image_names=(instruction-api dispatcher plantsim ingest-go processor-go archiver-go operator-dashboard portal-publisher)
  command -v k3d >/dev/null 2>&1 || { fail 5 "k3d is required for preempt"; return 5; }
  [[ -s "$RUN/wire-mb-s.txt" ]] || { fail 5 "run up first to set the measured load rate"; return 5; }

  k3d cluster create jammy-drill --no-lb --agents 0 --network "$PROJECT_NETWORK" \
    --image rancher/k3s:v1.37.2-k3s1 --kubeconfig-update-default=false --kubeconfig-switch-context=false \
    --k3s-arg '--disable=traefik,servicelb@server:*' --timeout 180s > "$RUN/k3d-create.log" 2>&1
  k3d kubeconfig get jammy-drill > "$RUN/kubeconfig"
  chmod 600 "$RUN/kubeconfig"
  local image
  for image in "${image_names[@]}"; do
    k3d image import --cluster jammy-drill \
      "ghcr.io/cloud4-final/jammy-application/$image:$DR_IMAGE_TAG"
  done
  kubectl --kubeconfig "$RUN/kubeconfig" label node k3d-jammy-drill-server-0 jammy.io/role=app --overwrite

  pg_b_ip=$(container_ip pg-b)
  nats_b_ip=$(container_ip nats-b)
  seaweed_ip=$(container_ip seaweedfs)
  ddb_ip=$(container_ip dynamodb-local)
  sqs_ip=$(container_ip elasticmq)
  sed -e "s|__SEAWEEDFS__|$seaweed_ip|g" \
    -e "s|__DDB__|$ddb_ip|g" \
    -e "s|__ELASTICMQ__|$sqs_ip|g" \
    ops/dr/drill/values-k3d.yaml > "$RUN/values-k3d.yaml"
  export KUBECONFIG_B="$RUN/kubeconfig" DR_EXTRA_VALUES="$RUN/values-k3d.yaml"

  compose --profile active stop api-b dispatcher-b plantsim-b
  kubectl --kubeconfig "$RUN/kubeconfig" create namespace jammy --dry-run=client -o yaml \
    | kubectl --kubeconfig "$RUN/kubeconfig" apply -f -
  kubectl --kubeconfig "$RUN/kubeconfig" -n jammy create secret generic jammy-platform-secrets \
    --from-literal="DATABASE_URL=postgres://jammy:jammy@$pg_b_ip:5432/jammy?sslmode=disable&connect_timeout=3" \
    --from-literal="NATS_URL=nats://$nats_b_ip:4222" \
    --from-literal="HMAC_KEYS=$(cat "$RUN/hmac-keys.json")" \
    --from-literal='DASHBOARD_USERS={"drill":"drill-password"}' \
    --from-literal=DASHBOARD_HMAC_SECRET=drill-dashboard-secret \
    --from-literal=AWS_ACCESS_KEY_ID=jammy --from-literal=AWS_SECRET_ACCESS_KEY=jammy
  "$HELM" --kubeconfig "$RUN/kubeconfig" install jammy-platform deploy/helm/jammy-platform -n jammy \
    -f deploy/helm/site-values/site-b.yaml -f "$RUN/values-k3d.yaml" \
    --set-string "global.image.tag=$DR_IMAGE_TAG" --wait=watcher --timeout 5m \
    > "$RUN/helm-standby.log" 2>&1

  alloc_cpu=$(kubectl --kubeconfig "$RUN/kubeconfig" get node k3d-jammy-drill-server-0 -o jsonpath='{.status.allocatable.cpu}')
  alloc_cpu_m=$(cpu_to_millicores "$alloc_cpu")
  requested_cpu_m=$(kubectl --kubeconfig "$RUN/kubeconfig" describe node k3d-jammy-drill-server-0 \
    | awk '$1 == "cpu" && $2 ~ /m$/ { sub(/m$/, "", $2); print $2; found=1; exit } END { if (!found) print 0 }')
  replicas=$(((alloc_cpu_m - requested_cpu_m - 100) / 500))
  ((replicas >= 0)) || replicas=0
  sed "s/replicas: 1/replicas: $replicas/" ops/dr/drill/fake-airflow.yaml > "$RUN/fake-airflow.yaml"
  kubectl --kubeconfig "$RUN/kubeconfig" apply -f "$RUN/fake-airflow.yaml"
  kubectl --kubeconfig "$RUN/kubeconfig" -n airflow-fake rollout status deploy/fake-airflow --timeout=180s
  kubectl --kubeconfig "$RUN/kubeconfig" -n jammy get deploy \
    -o custom-columns=N:.metadata.name,R:.spec.replicas --no-headers | sort \
    > "$RUN/standby-deployments.txt"

  dr_lease takeover --holder A > "$RUN/preempt-lease-init.json"
  run_id_json "$RUN/preempt-lease-init.json" <<'PY'
import json
import sys
lease = json.load(open(sys.argv[1], encoding="utf-8"))
if lease.get("holder") != "A" or lease.get("epoch") != 1:
    raise SystemExit("expected initial k3d drill lease A at epoch 1")
PY
  dr_dispatcher_a 0
  sleep 17
  if ops/dr/promote-b.sh --env ops/dr/env/k3d.sh > "$RUN/s3.txt" 2>&1; then
    no_s3_status=0
  else
    no_s3_status=$?
  fi
  [[ $no_s3_status -eq 12 ]] || { fail 4 "missing S3 Secret promotion returned $no_s3_status, expected 12"; return 4; }
  if ! grep -Fq 'ERROR s3-secret-missing' "$RUN/s3.txt" \
    || ! grep -Fq -- '--allow-no-s3' "$RUN/s3.txt"; then
    fail 4 "S3 refusal message is missing"
    return 4
  fi
  dr_lease get > "$RUN/preempt-lease-after-refusal.json"
  lease_now=$(cat "$RUN/preempt-lease-after-refusal.json")
  run_id_json "$lease_now" "$RUN/preempt-lease-init.json" <<'PY'
import json
import sys
current = json.loads(sys.argv[1])
initial = json.load(open(sys.argv[2], encoding="utf-8"))
if current.get("holder") != "A" or current.get("epoch") != initial.get("epoch"):
    raise SystemExit("S3 refusal changed the lease")
PY
  [[ $(dr_psql_b "/* dr:in_recovery */ SELECT pg_is_in_recovery()") == t ]] \
    || { fail 4 "pg-b left recovery after S3 refusal"; return 4; }
  kubectl --kubeconfig "$RUN/kubeconfig" -n jammy get deploy \
    -o custom-columns=N:.metadata.name,R:.spec.replicas --no-headers | sort \
    > "$RUN/standby-deployments-after-refusal.txt"
  diff -u "$RUN/standby-deployments.txt" "$RUN/standby-deployments-after-refusal.txt" > "$RUN/standby-refusal.diff" \
    || { fail 4 "S3 refusal changed standby deployment replicas"; return 4; }

  if ops/dr/promote-b.sh --env ops/dr/env/k3d.sh --allow-no-s3 >> "$RUN/s3.txt" 2>&1; then
    :
  else
    return $?
  fi
  s3_warning='WARN s3-secret-missing: archiver and portal-publisher scaled to 0; archiving is delayed while JetStream buffers (raw maxAge 6h) and portal publish is paused'
  grep -Fq "$s3_warning" "$RUN/s3.txt" || { fail 4 "allow-no-s3 warning is missing"; return 4; }
  kubectl --kubeconfig "$RUN/kubeconfig" -n jammy get deploy \
    -l 'app.kubernetes.io/component in (archiver-a1,archiver-a2,portal-publisher)' \
    -o custom-columns=N:.metadata.name,R:.spec.replicas,A:.status.availableReplicas --no-headers \
    > "$RUN/s3-zero-replicas.txt"
  awk 'NF { rows++; if ($2 != 0) bad=1 } END { if (rows == 0 || bad) exit 1 }' "$RUN/s3-zero-replicas.txt" \
    || { fail 4 "archiver and portal-publisher did not stay at zero replicas"; return 4; }
  kubectl --kubeconfig "$RUN/kubeconfig" -n jammy create secret generic jammy-meter-s3 \
    --from-literal=AWS_ACCESS_KEY_ID=jammy --from-literal=AWS_SECRET_ACCESS_KEY=jammy
  ops/dr/promote-b.sh --env ops/dr/env/k3d.sh >> "$RUN/s3.txt" 2>&1

  kubectl --kubeconfig "$RUN/kubeconfig" -n jammy get deploy -o json > "$RUN/active-deployments.json"
  if ! run_id_json "$RUN/active-deployments.json" <<'PY'
import json
import sys
deployments = json.load(open(sys.argv[1], encoding="utf-8"))["items"]
for deployment in deployments:
    desired = deployment.get("spec", {}).get("replicas", 1)
    available = deployment.get("status", {}).get("availableReplicas", 0)
    if available != desired:
        name = deployment.get("metadata", {}).get("name", "unknown")
        raise SystemExit(f"{name}: available {available}, desired {desired}")
PY
  then
    kubectl --kubeconfig "$RUN/kubeconfig" get events -A --field-selector reason=FailedScheduling -o wide \
      > "$RUN/failed-scheduling-events.txt"
    if grep -Fqi 'Insufficient memory' "$RUN/failed-scheduling-events.txt"; then
      fail 4 "Jammy pods are pending for insufficient memory; stop here and ask the lead"
    else
      fail 4 "one or more Jammy deployments did not reach their desired replicas"
    fi
    return 4
  fi
  kubectl --kubeconfig "$RUN/kubeconfig" -n jammy get deploy \
    -o custom-columns=N:.metadata.name,R:.spec.replicas,A:.status.availableReplicas \
    > "$RUN/active-deployments.txt"
  kubectl --kubeconfig "$RUN/kubeconfig" -n jammy get pods \
    -o custom-columns=N:.metadata.name,PC:.spec.priorityClassName > "$RUN/priority-pods.txt"
  pod_none=$(awk 'NR > 1 && ($2 == "<none>" || $2 == "") { count++ } END { print count+0 }' "$RUN/priority-pods.txt")
  [[ "$pod_none" == 0 ]] || { fail 4 "$pod_none jammy pods have no priority class"; return 4; }
  kubectl --kubeconfig "$RUN/kubeconfig" -n airflow-fake get deploy fake-airflow -o json > "$RUN/fake-airflow-after.json"
  run_id_json "$RUN/fake-airflow-after.json" <<'PY'
import json
import sys
deployment = json.load(open(sys.argv[1], encoding="utf-8"))
desired = deployment.get("spec", {}).get("replicas", 1)
available = deployment.get("status", {}).get("availableReplicas", 0)
if available >= desired:
    raise SystemExit("fake-airflow has not been preempted")
PY
  kubectl --kubeconfig "$RUN/kubeconfig" get events -A --field-selector reason=Preempted \
    -o custom-columns=NS:.involvedObject.namespace,N:.involvedObject.name --no-headers > "$RUN/preempted-events.txt"
  preempted=$(awk 'NF { if ($1 != "airflow-fake") bad=1; count++ } END { if (bad || count == 0) exit 1; print count }' "$RUN/preempted-events.txt") \
    || { fail 4 "expected Preempted events only for airflow-fake pods"; return 4; }
  kubectl --kubeconfig "$RUN/kubeconfig" -n kube-system get pods -o json > "$RUN/kube-system-pods.json"
  run_id_json "$RUN/kube-system-pods.json" <<'PY'
import json
import sys
pods = json.load(open(sys.argv[1], encoding="utf-8"))["items"]
not_running = []
for pod in pods:
    if pod.get("status", {}).get("phase") == "Running":
        continue
    completed_job = pod.get("status", {}).get("phase") == "Succeeded" and any(
        owner.get("kind") == "Job" for owner in pod.get("metadata", {}).get("ownerReferences", [])
    )
    if not completed_job:
        not_running.append(pod.get("metadata", {}).get("name", "unknown"))
if not_running:
    raise SystemExit("kube-system pods are not Running or completed Jobs: " + ", ".join(not_running))
PY

  (
    export KUBECONFIG_B="$RUN/kubeconfig" DR_EXTRA_VALUES="$RUN/values-k3d.yaml"
    # shellcheck source=ops/dr/env/k3d.sh
    source "$REPO_ROOT/ops/dr/env/k3d.sh"
    dr_dispatcher_b 0
    dr_standby_b
  )
  wait_for_fake_airflow
  {
    printf 'preempted=%s\n' "$preempted"
    printf 'fake_airflow_replicas=%s\n' "$replicas"
  } > "$RUN/preempt.txt"
  {
    ssh -n cp-b2 'sudo -n k3s kubectl get pods -A -o custom-columns=NS:.metadata.namespace,NAME:.metadata.name,PC:.spec.priorityClassName,PRIO:.spec.priority,NODE:.spec.nodeName'
    ssh -n cp-b2 'sudo -n k3s kubectl get priorityclass'
    ssh -n cp-b2 'sudo -n k3s kubectl describe nodes app-b1 app-b2'
    ssh -n cp-b2 'sudo -n k3s kubectl top nodes'
    ssh -n cp-b2 'sudo -n k3s kubectl -n jammy get deploy,secret'
  } > "$RUN/live-b-readonly.txt"
}

down() {
  local pid command_line remaining_containers remaining_volumes remaining_clusters
  if command -v k3d >/dev/null 2>&1 && k3d cluster list 2>/dev/null | awk 'NR > 1 {print $1}' | grep -Fxq jammy-drill; then
    k3d cluster delete jammy-drill
  fi
  compose --profile active --profile build down -v --remove-orphans
  if docker ps -aq --filter name='^jammy-drill-loadgen$' | grep -q .; then
    docker rm -f jammy-drill-loadgen >/dev/null
  fi
  if [[ -f "$RUN/pids" ]]; then
    while IFS= read -r pid; do
      [[ "$pid" =~ ^[0-9]+$ ]] || continue
      command_line=$(ps -o command= -p "$pid" 2>/dev/null || true)
      if [[ "$command_line" == *ops/dr/drill/client.py* ]]; then
        kill -TERM "$pid" 2>/dev/null || true
        for _ in {1..20}; do
          command_line=$(ps -o command= -p "$pid" 2>/dev/null || true)
          [[ "$command_line" == *ops/dr/drill/client.py* ]] || break
          sleep 0.25
        done
        command_line=$(ps -o command= -p "$pid" 2>/dev/null || true)
        if [[ "$command_line" == *ops/dr/drill/client.py* ]]; then
          kill -KILL "$pid" 2>/dev/null || true
        fi
      fi
    done < "$RUN/pids"
    : > "$RUN/pids"
  fi
  remaining_containers=$(docker ps -a --filter name=jammy-drill -q)
  [[ -z "$remaining_containers" ]] || { fail 5 "jammy-drill containers remain after cleanup"; return 5; }
  remaining_volumes=$(docker volume ls -q --filter name=jammy-drill)
  [[ -z "$remaining_volumes" ]] || { fail 5 "jammy-drill volumes remain after cleanup"; return 5; }
  if command -v k3d >/dev/null 2>&1; then
    remaining_clusters=$(k3d cluster list 2>/dev/null | awk 'NR > 1 && $1 == "jammy-drill" { print $1 }')
    [[ -z "$remaining_clusters" ]] || { fail 5 "jammy-drill k3d cluster remains after cleanup"; return 5; }
  fi
}

case "$COMMAND" in
  up) up ;;
  a-to-b) a_to_b ;;
  rejoin) rejoin ;;
  b-to-a) b_to_a ;;
  epoch-reset) epoch_reset ;;
  preempt) preempt ;;
  down) down ;;
esac

#!/usr/bin/env bash
set -Eeuo pipefail

mode=dry-run
bin_dir=${TASK15_BIN_DIR:-/tmp/task15-monitoring-bin}
scratch_root=${TASK15_SCRATCH_ROOT:-${TMPDIR:-/tmp}}
duration_seconds=300
poll_seconds=15
warmup_seconds=315

usage() {
  cat <<'USAGE'
Usage: redundancy-test.sh [--dry-run | --run] [--bin-dir PATH]
                          [--scratch-root PATH] [--duration-seconds N]
                          [--warmup-seconds N]

The default is --dry-run. --run starts local VictoriaMetrics and three local
vmagent processes, takes relay 1 down for five minutes, then verifies its queue
drains after restart. It binds only to 127.0.0.1 and stops only saved child PIDs.
USAGE
}

fail() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

while (($# > 0)); do
  case "$1" in
    --dry-run)
      mode=dry-run
      shift
      ;;
    --run)
      mode=run
      shift
      ;;
    --bin-dir)
      (($# >= 2)) || fail '--bin-dir requires a path'
      bin_dir=$2
      shift 2
      ;;
    --scratch-root)
      (($# >= 2)) || fail '--scratch-root requires a path'
      scratch_root=$2
      shift 2
      ;;
    --duration-seconds)
      (($# >= 2)) || fail '--duration-seconds requires a number'
      duration_seconds=$2
      shift 2
      ;;
    --poll-seconds)
      (($# >= 2)) || fail '--poll-seconds requires a number'
      poll_seconds=$2
      shift 2
      ;;
    --warmup-seconds)
      (($# >= 2)) || fail '--warmup-seconds requires a number'
      warmup_seconds=$2
      shift 2
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      usage >&2
      fail "unknown argument: $1"
      ;;
  esac
done

[[ "$duration_seconds" =~ ^[0-9]+$ ]] || fail 'duration must be an integer number of seconds'
[[ "$poll_seconds" =~ ^[1-9][0-9]*$ ]] || fail 'poll interval must be a positive integer'
[[ "$warmup_seconds" =~ ^[0-9]+$ ]] || fail 'warmup must be an integer number of seconds'

if [[ "$mode" == dry-run ]]; then
  printf 'DRY RUN: bind only to localhost ports 18428, 18431, 18432, 18433, and 18439.\n'
  printf 'Would run VictoriaMetrics with 30s dedup, two vmagent relay receivers, a sender, and a local /metrics fixture.\n'
  printf 'Would warm up samples for %s seconds, stop relay 1 by its saved PID for %s seconds, verify count(up) and 5m sample age, restart it, and wait for the sender queue to drain.\n' "$warmup_seconds" "$duration_seconds"
  printf 'No processes will be started. Use --run to execute the offline proof.\n'
  exit 0
fi

vm_binary=$bin_dir/victoria-metrics-prod
vmagent_binary=$bin_dir/vmagent-prod
[[ -x "$vm_binary" ]] || fail "VictoriaMetrics binary is missing or not executable in $bin_dir"
[[ -x "$vmagent_binary" ]] || fail "vmagent binary is missing or not executable in $bin_dir"
for command_name in curl jq python3 awk; do
  command -v "$command_name" >/dev/null 2>&1 || fail "required command is missing: $command_name"
done

run_dir=$(mktemp -d "$scratch_root/task15-relay-proof.XXXXXX")
chmod 700 "$run_dir"
exec > >(tee -a "$run_dir/summary.log") 2>&1
printf 'Artifacts: %s\n' "$run_dir"

vm_pid=
relay1_pid=
relay2_pid=
sender_pid=
metrics_pid=
range_ready=0

stop_owned_pid() {
  local owned_pid=${1:-}
  [[ -n "$owned_pid" ]] || return 0
  if kill -0 "$owned_pid" 2>/dev/null; then
    kill "$owned_pid"
  fi
  wait "$owned_pid" 2>/dev/null || true
}

cleanup() {
  stop_owned_pid "$sender_pid"
  stop_owned_pid "$relay1_pid"
  stop_owned_pid "$relay2_pid"
  stop_owned_pid "$metrics_pid"
  stop_owned_pid "$vm_pid"
}

trap cleanup EXIT
trap 'exit 130' INT TERM
trap 'printf "ERROR: command failed at line %s (status %s): %s\\n" "$LINENO" "$?" "$BASH_COMMAND" >&2' ERR

cat >"$run_dir/metrics_server.py" <<'PY'
from http.server import BaseHTTPRequestHandler, HTTPServer


class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        body = b"# HELP offline_relay_probe A local relay proof fixture.\n# TYPE offline_relay_probe gauge\noffline_relay_probe 1\n"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format, *_args):
        return


HTTPServer(("127.0.0.1", 18439), MetricsHandler).serve_forever()
PY

cat >"$run_dir/scrape.yml" <<'YAML'
global:
  scrape_interval: 5s
scrape_configs:
  - job_name: local-node-exporter
    static_configs:
      - targets: ["127.0.0.1:18439"]
YAML

python3 - <<'CHECK_PORTS'
import socket
import sys

ports = (18428, 18431, 18432, 18433, 18439)
busy = []
for port in ports:
    sock = socket.socket()
    try:
        sock.bind(("127.0.0.1", port))
    except OSError:
        busy.append(port)
    finally:
        sock.close()
if busy:
    print("Ports already in use: " + ", ".join(map(str, busy)), file=sys.stderr)
    raise SystemExit(1)
CHECK_PORTS

"$vm_binary" -storageDataPath="$run_dir/vm-data" -httpListenAddr=127.0.0.1:18428 -dedup.minScrapeInterval=30s -retentionPeriod=1d >"$run_dir/vm.log" 2>&1 &
vm_pid=$!
printf '%s\n' "$vm_pid" >"$run_dir/vm.pid"

start_relay1() {
  "$vmagent_binary" -httpListenAddr=127.0.0.1:18431 -remoteWrite.url=http://127.0.0.1:18428/api/v1/write -remoteWrite.tmpDataPath="$run_dir/relay1-buffer" -remoteWrite.maxDiskUsagePerURL=2GB >"$run_dir/relay1.log" 2>&1 &
  relay1_pid=$!
  printf '%s\n' "$relay1_pid" >"$run_dir/relay1.pid"
}

start_relay2() {
  "$vmagent_binary" -httpListenAddr=127.0.0.1:18432 -remoteWrite.url=http://127.0.0.1:18428/api/v1/write -remoteWrite.tmpDataPath="$run_dir/relay2-buffer" -remoteWrite.maxDiskUsagePerURL=2GB >"$run_dir/relay2.log" 2>&1 &
  relay2_pid=$!
  printf '%s\n' "$relay2_pid" >"$run_dir/relay2.pid"
}

wait_http() {
  local url=$1
  local attempts=0
  until curl -fsS --max-time 2 "$url" >/dev/null 2>&1; do
    ((attempts += 1))
    ((attempts < 60)) || fail "timed out waiting for local endpoint $url"
    sleep 1
  done
}

start_relay1
start_relay2
python3 "$run_dir/metrics_server.py" >"$run_dir/metrics.log" 2>&1 &
metrics_pid=$!
"$vmagent_binary" -promscrape.config="$run_dir/scrape.yml" -remoteWrite.url=http://127.0.0.1:18431/api/v1/write -remoteWrite.url=http://127.0.0.1:18432/api/v1/write -remoteWrite.tmpDataPath="$run_dir/sender-buffer" -httpListenAddr=127.0.0.1:18433 >"$run_dir/sender.log" 2>&1 &
sender_pid=$!
printf '%s\n' "$sender_pid" >"$run_dir/sender.pid"

wait_http http://127.0.0.1:18428/health
wait_http http://127.0.0.1:18431/health
wait_http http://127.0.0.1:18432/health
wait_http http://127.0.0.1:18433/health
wait_http http://127.0.0.1:18439/metrics
printf 'Local VictoriaMetrics, relay, sender, and fixture HTTP endpoints are ready.\n'

query_value() {
  local expression=$1
  curl -fsSG --max-time 5 http://127.0.0.1:18428/api/v1/query --data-urlencode "query=$expression" |
    jq -er '.data.result[0].value[1]'
}

check_arrival() {
  local count age
  count=$(query_value 'count(up)')
  [[ "$count" == 1 ]] || fail "count(up) is $count; expected one fixture target"
  if ((range_ready)); then
    age=$(query_value 'max_over_time((time()-timestamp(up))[5m:5s])')
  else
    age=$(query_value 'time()-timestamp(up)')
  fi
  awk -v sample_age="$age" 'BEGIN { if (sample_age >= 60) exit 1 }' || fail "latest up sample is ${age}s old; expected <60s"
  printf 'Sample check: count(up)=%s, age=%ss%s.\n' "$count" "$age" "$([[ $range_ready -eq 1 ]] && printf ' (5m range)')"
}

sender_pending_bytes() {
  curl -fsS --max-time 5 http://127.0.0.1:18433/metrics |
    awk '$1 ~ /^vmagent_remotewrite_pending_data_bytes/ { total += $NF } END { printf "%.0f\n", total }'
}

wait_for_first_sample=0
until query_value 'count(up)' >/dev/null 2>&1; do
  ((wait_for_first_sample += 1))
  ((wait_for_first_sample < 60)) || fail 'timed out waiting for the first sample in VictoriaMetrics'
  sleep 1
done
check_arrival
printf 'First sample received. Warming up the 5m subquery for %s seconds.\n' "$warmup_seconds"
warmup_deadline=$((SECONDS + warmup_seconds))
while ((SECONDS < warmup_deadline)); do
  check_arrival
  sleep "$poll_seconds"
done
range_ready=1
check_arrival
printf 'Baseline: count(up)=1 and max_over_time sample age <60s.\n'

stop_owned_pid "$relay1_pid"
relay1_pid=
printf 'Stopped relay 1 with its saved PID; relay 2 remains active for %s seconds.\n' "$duration_seconds"
failure_deadline=$((SECONDS + duration_seconds))
while ((SECONDS < failure_deadline)); do
  check_arrival
  sleep "$poll_seconds"
done
pending_before_restart=$(sender_pending_bytes)
((pending_before_restart > 0)) || fail 'sender remote-write queue did not grow while relay 1 was stopped'
printf 'During relay 1 outage: count(up)=1, sample age <60s, sender pending bytes=%s.\n' "$pending_before_restart"

start_relay1
printf 'Restarted relay 1 with a new saved PID; waiting up to 180 seconds for pending data to drain.\n'
drain_deadline=$((SECONDS + 180))
drain_streak=0
while ((SECONDS < drain_deadline)); do
  check_arrival
  pending_after_restart=$(sender_pending_bytes)
  if ((pending_after_restart == 0)); then
    ((drain_streak += 1))
    ((drain_streak >= 2)) && break
  else
    drain_streak=0
  fi
  sleep "$poll_seconds"
done
((drain_streak >= 2)) || fail "sender queue did not drain to zero; latest pending bytes=${pending_after_restart:-unknown}"
check_arrival
printf 'Recovered: sender pending bytes=0 for two polls; count(up)=1 and latest sample age <60s.\n'
printf 'PASS: relay redundancy proof completed. Logs and PID records are in %s.\n' "$run_dir"

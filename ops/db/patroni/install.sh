#!/usr/bin/env bash
# Usage: ops/db/patroni/install.sh [--port 5432|5433] [--phase bin|takeover|all]   (run on the Mac)
#   bin:      preflight, binaries in /opt/jammy-hadr-PORT, units (not enabled), rendered configs. No service impact.
#   takeover: start etcd x3, hand PostgreSQL to Patroni (db-main, db-a2, db-a1), db_b2 multi-host conninfo.
# 5433 never touches the 5432 cluster: every path, unit and port comes from hadr_port_vars.
set -euo pipefail
set +x
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source-path=SCRIPTDIR source=../common.sh
. "$HERE/../common.sh"
PHASE=all
ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --phase) [ $# -ge 2 ] || die "--phase needs a value" 2; PHASE=$2; shift 2 ;;
    *) ARGS+=("$1"); shift ;;
  esac
done
case "$PHASE" in bin|takeover|all) ;; *) die "unknown phase $PHASE" 2 ;; esac
parse_port "${ARGS[@]+"${ARGS[@]}"}"

node() { # node subcommand [arg]
  local n=$1
  shift
  cat "$HERE/../common.sh" "$HERE/node.sh" | on "$n" "sudo bash -s -- $1 $PG_PORT ${2:-}"
}
role_of() { [ "$1" = db-main ] && echo primary || echo replica; }
patronictl_json() { on db-main "sudo -u postgres $HADR_ROOT/venv/bin/patronictl -c $HADR_ETC/patroni.yml list -f json"; }

phase_bin() {
  local n repl_ci
  for n in $DB_NODES; do node "$n" preflight "$(role_of "$n")"; done
  repl_ci=$(on db-a1 "sudo -u postgres psql -p $PG_PORT -XAtc 'show primary_conninfo'")
  HADR_REPLICATION_PASSWORD=$(printf '%s' "$repl_ci" | python3 -c 'import re,sys; m=re.search(r"(?:^| )password=(\S+)", sys.stdin.read()); print(m.group(1).strip("\x27") if m else "", end="")')
  unset repl_ci
  printf '%s' "$HADR_REPLICATION_PASSWORD" | grep -Eq '^[A-Za-z0-9._~+/=-]+$' || die "replication password missing or has unsupported characters" 3
  HADR_REST_PASSWORD=$(openssl rand -hex 16)
  export HADR_REPLICATION_PASSWORD HADR_REST_PASSWORD
  export HADR_SCOPE=$SCOPE HADR_PG_PORT=$PG_PORT HADR_REST_PORT=$REST_PORT HADR_ETCD_CLIENT=$ETCD_CLIENT \
    HADR_ETCD_PEER=$ETCD_PEER HADR_PGDATA=$PGDATA HADR_ETC_DIR=$ETC_DIR HADR_HADR_VAR=$HADR_VAR
  for n in $DB_NODES; do
    node "$n" install-bin
    node "$n" units
    HADR_MEMBER=$(node_member "$n") HADR_NODE_IP=$(node_ip "$n") python3 "$HERE/render.py" "$HERE/etcd.conf.j2" \
      | on "$n" "sudo install -D -o postgres -g postgres -m 0600 /dev/stdin $HADR_ETC/etcd.conf.yml"
    HADR_MEMBER=$(node_member "$n") HADR_NODE_IP=$(node_ip "$n") python3 "$HERE/render.py" "$HERE/patroni.yml.j2" \
      | on "$n" "sudo install -D -o postgres -g postgres -m 0600 /dev/stdin $HADR_ETC/patroni.yml"
    node "$n" validate
  done
  unset HADR_REPLICATION_PASSWORD HADR_REST_PASSWORD
  log "phase bin done port=$PG_PORT"
}

phase_takeover() {
  local n pids="" p health
  for n in $DB_NODES; do node "$n" status; done
  for n in $DB_NODES; do node "$n" start-etcd & pids="$pids $!"; done
  for p in $pids; do wait "$p" || die "etcd start failed; run ops/db/patroni/revert.sh --port $PG_PORT" 4; done
  health=$(on db-main "$HADR_ROOT/etcd/etcdctl --endpoints=http://10.11.11.1:$ETCD_CLIENT,http://10.11.21.1:$ETCD_CLIENT,http://10.11.31.1:$ETCD_CLIENT endpoint health 2>&1")
  printf '%s\n' "$health"
  [ "$(printf '%s\n' "$health" | grep -c 'is healthy')" = 3 ] || die "etcd not 3/3 healthy; run revert.sh --port $PG_PORT" 4
  log "TAKEOVER_START $(python3 -c 'import time; print(f"{time.time():.3f}")')"
  node db-main takeover primary
  node db-a2 takeover replica
  node db-a1 takeover replica
  log "TAKEOVER_END $(python3 -c 'import time; print(f"{time.time():.3f}")')"
  cat "$HERE/../common.sh" "$HERE/node.sh" | on "$B2_NODE" "sudo bash -s -- b2-apply $PG_PORT"
  check_cluster
}

check_cluster() {
  local out cluster_ok attempt
  out=
  for attempt in $(seq 1 31); do
    cluster_ok=
    if out=$(patronictl_json 2>&1); then
      if cluster_ok=$(printf '%s\n' "$out" | python3 -c '
import json, sys
m = {r["Member"]: r for r in json.load(sys.stdin)}
assert sorted(m) == ["db_a1", "db_a2", "db_main"], m
assert m["db_main"]["Role"] == "Leader" and m["db_main"]["State"] == "running", m["db_main"]
reps = [m["db_a1"], m["db_a2"]]
assert all(r["State"] == "streaming" for r in reps), reps
assert sorted(r["Role"] for r in reps) == ["Replica", "Sync Standby"], reps
assert len({r["TL"] for r in m.values()}) == 1, m
print("CLUSTER_OK leader=db_main sync=" + [r["Member"] for r in reps if r["Role"] == "Sync Standby"][0])
      ' 2>/dev/null); then
        printf '%s\n' "$cluster_ok"
        return 0
      fi
    fi
    if [ "$attempt" -lt 31 ]; then sleep 2; fi
  done
  [ -z "$out" ] || printf '%s\n' "$out" >&2
  die "cluster check failed after 60 seconds" 4
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  case "$PHASE" in
    bin) phase_bin ;;
    takeover) phase_takeover ;;
    all) phase_bin; phase_takeover ;;
  esac
fi

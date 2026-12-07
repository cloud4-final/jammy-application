#!/usr/bin/env bash
# Runs ON a DB VM as root. install.sh/revert.sh send common.sh + this file through stdin:
#   cat ops/db/common.sh ops/db/patroni/node.sh | ssh db-X 'sudo bash -s -- SUBCOMMAND PORT [ARG]'
# shellcheck source-path=SCRIPTDIR source=../common.sh
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "node.sh must run as root" >&2; exit 2; }
SUB=$1
hadr_port_vars "$2"
ARG=${3:-}
PGCTL=/usr/lib/postgresql/17/bin/pg_ctl
AUTO=$PGDATA/postgresql.auto.conf
# Backups live outside PGDATA: pg_rewind copies PGDATA files from the new primary.
BK=$HADR_VAR/postgresql.auto.conf.pre-hadr
UV_URL=https://github.com/astral-sh/uv/releases/download/0.12.24/uv-x86_64-unknown-linux-gnu.tar.gz
UV_SHA=b4dfaef47d491a7296981f8374a4595f55dbf84e8937c8ecd2983574d8bb3da6
ETCD_URL=https://github.com/etcd-io/etcd/releases/download/v3.7.4/etcd-v3.7.4-linux-amd64.tar.gz
ETCD_SHA=a0d47d07d081c12611fe69dc81a16ae8dd758401c0fe3a83d508823a1dac558e

pg() { runuser -u postgres -- psql -p "$1" -XAtq -v ON_ERROR_STOP=1 -c "$2"; }
pgdata_list() { find "$PGDATA" -mindepth 1 -maxdepth 1 -printf '%f\n' | sort; }
pg_running() { runuser -u postgres -- "$PGCTL" -D "$PGDATA" status >/dev/null 2>&1; }
port_free() { ! ss -ltnH "( sport = :$1 )" | grep -q .; }
wait_http() { # url expected_code seconds
  local _
  for _ in $(seq 1 "$3"); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' "$1" || true)" = "$2" ] && return 0
    sleep 1
  done
  echo "TIMEOUT waiting for $2 from $1" >&2; return 1
}
wait_streaming() { # port pgdata seconds
  local _
  for _ in $(seq 1 "$3"); do
    [ "$(pg "$1" "select coalesce((select status from pg_stat_wal_receiver), 'none')")" = streaming ] && return 0
    sleep 1
  done
  echo "TIMEOUT waiting for walreceiver streaming on port $1" >&2; return 1
}

validate_expected_finding() {
  local line=$1 ip etcd_re rest listen_re
  case "$line" in
    etcd3.hosts.*)
      etcd_re='^etcd3\.hosts\.[0-9]+ (.*)$'
      [[ "$line" =~ $etcd_re ]] || return 1
      rest=${BASH_REMATCH[1]}
      for ip in 10.11.11.1 10.11.21.1 10.11.31.1; do
        [ "$rest" = "$ip:$ETCD_CLIENT didn't pass validation: $ip:$ETCD_CLIENT is not reachable" ] && return 0
      done
      return 1
      ;;
    postgresql.listen*)
      listen_re="^postgresql\\.listen [^[:space:]]+:${PG_PORT} didn't pass validation: Port ${PG_PORT} is already in use\\.$"
      [[ "$line" =~ $listen_re ]]
      ;;
    *) return 1 ;;
  esac
}

case "$SUB" in
  preflight) # ARG = primary|replica
    [ "$(/usr/lib/postgresql/17/bin/postgres --version)" = "postgres (PostgreSQL) 17.12 (Ubuntu 17.12-1.pgdg24.04+1)" ] || { echo "PG_VERSION_MISMATCH" >&2; exit 3; }
    [ -x /usr/bin/python3.12 ] || { echo "NO_PYTHON312" >&2; exit 3; }
    for p in "$ETCD_CLIENT" "$ETCD_PEER" "$REST_PORT"; do port_free "$p" || { echo "PORT_BUSY $p" >&2; exit 3; }; done
    for d in "$HADR_ROOT" "$HADR_ETC" "$HADR_VAR" "$PGDATA/postgresql.conf" "$PGDATA/patroni.dynamic.json" "$BK" \
             "/etc/systemd/system/$ETCD_UNIT" "/etc/systemd/system/$PATRONI_UNIT"; do
      [ ! -e "$d" ] || { echo "ALREADY_EXISTS $d" >&2; exit 3; }
    done
    systemctl is-active --quiet "$PG_UNIT" || { echo "PG_UNIT_NOT_ACTIVE $PG_UNIT" >&2; exit 3; }
    want=$([ "$ARG" = primary ] && echo f || echo t)
    [ "$(pg "$PG_PORT" "select pg_is_in_recovery()")" = "$want" ] || { echo "ROLE_MISMATCH want_in_recovery=$want" >&2; exit 3; }
    got=$(pg "$PG_PORT" "select string_agg(name||'='||setting, ',' order by name) from pg_settings where name in ('data_checksums','max_connections','max_locks_per_transaction','max_prepared_transactions','max_replication_slots','max_wal_senders','max_worker_processes','track_commit_timestamp','wal_level','wal_log_hints')")
    [ "$got" = "data_checksums=on,max_connections=100,max_locks_per_transaction=64,max_prepared_transactions=0,max_replication_slots=10,max_wal_senders=10,max_worker_processes=8,track_commit_timestamp=off,wal_level=replica,wal_log_hints=on" ] \
      || { echo "SETTINGS_MISMATCH $got" >&2; exit 3; }
    echo "PREFLIGHT_OK $(hostname) port=$PG_PORT role=$ARG"
    ;;
  install-bin)
    mkdir -p "$HADR_ROOT/dl" "$HADR_ROOT/etcd"
    curl -fsSL -o "$HADR_ROOT/dl/uv.tgz" "$UV_URL"
    echo "$UV_SHA  $HADR_ROOT/dl/uv.tgz" | sha256sum -c --quiet -
    curl -fsSL -o "$HADR_ROOT/dl/etcd.tgz" "$ETCD_URL"
    echo "$ETCD_SHA  $HADR_ROOT/dl/etcd.tgz" | sha256sum -c --quiet -
    tar -xzf "$HADR_ROOT/dl/uv.tgz" -C "$HADR_ROOT/dl"
    tar -xzf "$HADR_ROOT/dl/etcd.tgz" -C "$HADR_ROOT/etcd" --strip-components=1
    export UV_CACHE_DIR=$HADR_ROOT/dl/cache UV_PYTHON_DOWNLOADS=never
    "$HADR_ROOT/dl/uv-x86_64-unknown-linux-gnu/uv" venv --quiet --python /usr/bin/python3.12 "$HADR_ROOT/venv"
    "$HADR_ROOT/dl/uv-x86_64-unknown-linux-gnu/uv" pip install --quiet --python "$HADR_ROOT/venv/bin/python" \
      --exclude-newer 2026-12-05T00:00:00Z 'patroni[etcd3,psycopg3]==4.1.5' 'psycopg[binary]==3.3.9' 'python-etcd==0.4.5'
    rm -rf "$HADR_ROOT/dl"
    chown -R root:root "$HADR_ROOT"
    [ "$("$HADR_ROOT/venv/bin/patroni" --version)" = "patroni 4.1.5" ] || { echo "PATRONI_VERSION_MISMATCH" >&2; exit 3; }
    "$HADR_ROOT/etcd/etcd" --version | grep -qx 'etcd Version: 3.7.4' || { echo "ETCD_VERSION_MISMATCH" >&2; exit 3; }
    echo "BIN_OK $(hostname) patroni=4.1.5 etcd=3.7.4"
    ;;
  units)
    install -d -o postgres -g postgres -m 0700 "$HADR_VAR" "$HADR_VAR/etcd" "$HADR_VAR/log"
    printf '%s\n' "[Unit]" "Description=jammy HA/DR experiment etcd (port $PG_PORT, ops/db/patroni)" \
      "After=network-online.target" "" "[Service]" "Type=notify" "User=postgres" "Group=postgres" \
      "ExecStart=$HADR_ROOT/etcd/etcd --config-file $HADR_ETC/etcd.conf.yml" "Restart=no" \
      "TimeoutStartSec=90" "LimitNOFILE=65536" > "/etc/systemd/system/$ETCD_UNIT"
    printf '%s\n' "[Unit]" "Description=jammy HA/DR experiment Patroni (port $PG_PORT, ops/db/patroni)" \
      "After=network-online.target $ETCD_UNIT" "" "[Service]" "Type=simple" "User=postgres" "Group=postgres" \
      "ExecStart=$HADR_ROOT/venv/bin/patroni $HADR_ETC/patroni.yml" "ExecReload=/bin/kill -s HUP \$MAINPID" \
      "KillMode=process" "TimeoutSec=60" "Restart=no" > "/etc/systemd/system/$PATRONI_UNIT"
    systemctl daemon-reload
    echo "UNITS_OK $(hostname) $ETCD_UNIT $PATRONI_UNIT (not enabled)"
    ;;
  validate)
    if validate_output=$(runuser -u postgres -- "$HADR_ROOT/venv/bin/patroni" --validate-config "$HADR_ETC/patroni.yml" 2>&1); then
      [ -z "$validate_output" ] || printf '%s\n' "$validate_output"
      echo "CONFIG_OK $(hostname)"
    else
      validate_rc=$?
      validate_expected=()
      validate_expected_count=0
      unexpected_line=
      while IFS= read -r line || [ -n "$line" ]; do
        [ -n "$line" ] || continue
        if validate_expected_finding "$line"; then
          validate_expected+=("$line")
          validate_expected_count=$((validate_expected_count + 1))
        else
          unexpected_line=1
        fi
      done <<< "$validate_output"
      if [ -n "$unexpected_line" ]; then
        printf '%s\n' "$validate_output" >&2
        exit "$validate_rc"
      fi
      if [ "$validate_expected_count" -eq 0 ]; then
        printf 'PATRONI_VALIDATION_FAILED: validator exited %s with no findings; refusing CONFIG_OK\n' \
          "$validate_rc" >&2
        exit "$validate_rc"
      fi
      for line in "${validate_expected[@]}"; do
        printf 'VALIDATE_EXPECTED %s\n' "$line"
      done
      echo "CONFIG_OK $(hostname)"
    fi
    ;;
  start-etcd)
    systemctl start "$ETCD_UNIT"
    echo "ETCD_STARTED $(hostname)"
    ;;
  takeover) # ARG = primary|replica
    [ ! -e "$BK" ] || { echo "STALE $BK" >&2; exit 3; }
    pgdata_list > "$HADR_VAR/pgdata-before.txt"
    systemctl stop "$PG_UNIT"
    ! pg_running || { echo "PG_STILL_RUNNING" >&2; exit 3; }
    systemctl mask --runtime --quiet "$PG_UNIT"
    cp -p "$AUTO" "$BK"
    if [ "$ARG" = replica ]; then
      grep -vE '^[[:space:]]*(primary_conninfo|primary_slot_name)[[:space:]]*=' "$BK" > "$AUTO.tmp-hadr" || true
      cat "$AUTO.tmp-hadr" > "$AUTO"
      rm -f "$AUTO.tmp-hadr"
    fi
    systemctl start "$PATRONI_UNIT"
    ip=$(hostname -I | awk '{print $1}')
    wait_http "http://$ip:$REST_PORT/$ARG" 200 90
    echo "TAKEOVER_OK $(hostname) role=$ARG"
    ;;
  handback) # ARG = primary|replica
    if [ ! -e "$BK" ] && ! systemctl is-active --quiet "$PATRONI_UNIT"; then
      systemctl unmask --runtime --quiet "$PG_UNIT" 2>/dev/null || true
      systemctl is-active --quiet "$PG_UNIT" || { echo "NOTHING_TO_HAND_BACK but $PG_UNIT inactive" >&2; exit 5; }
      echo "NOTHING_TO_HAND_BACK $(hostname)"; exit 0
    fi
    systemctl stop "$PATRONI_UNIT" || true
    if pg_running; then runuser -u postgres -- "$PGCTL" -D "$PGDATA" -m fast -w -t 60 stop; fi
    [ -e "$BK" ] || { echo "MISSING $BK" >&2; exit 5; }
    cat "$BK" > "$AUTO"
    rm -f "$BK"
    if [ "$ARG" = replica ]; then
      install -o postgres -g postgres -m 0600 /dev/null "$PGDATA/standby.signal"
    else
      rm -f "$PGDATA/standby.signal"
    fi
    rm -f "$PGDATA/postgresql.conf" "$PGDATA/patroni.dynamic.json" "$PGDATA/postgresql.base.conf"
    # pg_rewind copies leftovers of the source's pg_basebackup; they are not used by a running cluster
    for f in backup_manifest backup_label.old postgresql.conf.backup; do
      grep -qx "$f" "$HADR_VAR/pgdata-before.txt" || rm -f "${PGDATA:?}/$f"
    done
    ignore='^(postmaster\.pid|postmaster\.opts|standby\.signal)$'
    extra=$(pgdata_list | comm -13 "$HADR_VAR/pgdata-before.txt" - | grep -vE "$ignore" || true)
    missing=$(pgdata_list | comm -23 "$HADR_VAR/pgdata-before.txt" - | grep -vE "$ignore" || true)
    [ -z "$extra$missing" ] || { echo "PGDATA_DIFFERS extra=[$extra] missing=[$missing]" >&2; exit 5; }
    systemctl unmask --runtime --quiet "$PG_UNIT"
    systemctl start "$PG_UNIT"
    for _ in $(seq 1 60); do runuser -u postgres -- pg_isready -q -p "$PG_PORT" && break; sleep 1; done
    runuser -u postgres -- pg_isready -q -p "$PG_PORT" || { echo "PG_NOT_READY" >&2; exit 5; }
    if [ "$ARG" = replica ]; then
      pg "$PG_PORT" "select count(pg_drop_replication_slot(slot_name)) from pg_replication_slots where not active" >/dev/null
      wait_streaming "$PG_PORT" "$PGDATA" 60
    else
      pg "$PG_PORT" "select count(pg_drop_replication_slot(slot_name)) from pg_replication_slots where not active and slot_name not in ('db_a1','db_a2','db_b2')" >/dev/null
    fi
    echo "HANDBACK_OK $(hostname) role=$ARG slots=$(pg "$PG_PORT" "select coalesce(string_agg(slot_name, ',' order by slot_name), '') from pg_replication_slots")"
    ;;
  b2-apply)
    BAUTO=$B2_PGDATA/postgresql.auto.conf
    [ ! -e "$BAUTO.pre-hadr" ] || { echo "STALE $BAUTO.pre-hadr" >&2; exit 3; }
    cp -p "$BAUTO" "$BAUTO.pre-hadr"
    python3 - "$BAUTO" <<'PY'
import re, sys
path = sys.argv[1]
text = open(path, encoding="utf-8").read()
m = re.search(r"^primary_conninfo = '(.*)'$", text, re.M)
if not m:
    sys.exit("NO_PRIMARY_CONNINFO")
ci = m.group(1)
host = re.compile(r"(^| )host=10\.11\.11\.1( |$)")
tsa = re.compile(r"(^| )target_session_attrs=any( |$)")
if not host.search(ci) or not tsa.search(ci):
    sys.exit("UNEXPECTED_CONNINFO_SHAPE")
ci = host.sub(r"\1host=10.11.11.1,10.11.21.1,10.11.31.1\2", ci, count=1)
ci = tsa.sub(r"\1target_session_attrs=read-write\2", ci, count=1)
with open(path, "w", encoding="utf-8") as f:
    f.write(text[:m.start(1)] + ci + text[m.end(1):])
PY
    pg "$B2_PORT" "select pg_reload_conf()" >/dev/null
    sleep 2
    wait_streaming "$B2_PORT" "$B2_PGDATA" 60
    echo "B2_APPLY_OK $(hostname) sender=$(pg "$B2_PORT" "select sender_host from pg_stat_wal_receiver")"
    ;;
  b2-revert)
    BAUTO=$B2_PGDATA/postgresql.auto.conf
    if [ ! -e "$BAUTO.pre-hadr" ]; then echo "B2_NOT_APPLIED $(hostname)"; exit 0; fi
    cat "$BAUTO.pre-hadr" > "$BAUTO"
    rm -f "$BAUTO.pre-hadr"
    pg "$B2_PORT" "select pg_reload_conf()" >/dev/null
    sleep 2
    wait_streaming "$B2_PORT" "$B2_PGDATA" 120
    echo "B2_REVERT_OK $(hostname) sender=$(pg "$B2_PORT" "select sender_host from pg_stat_wal_receiver")"
    ;;
  remove)
    systemctl is-active --quiet "$PATRONI_UNIT" && { echo "PATRONI_STILL_ACTIVE" >&2; exit 5; }
    [ ! -e "$BK" ] || { echo "HANDBACK_NOT_DONE" >&2; exit 5; }
    for u in "$PATRONI_UNIT" "$ETCD_UNIT"; do
      systemctl stop "$u" 2>/dev/null || true
      systemctl reset-failed "$u" 2>/dev/null || true
      rm -f "/etc/systemd/system/$u"
    done
    systemctl daemon-reload
    rm -rf "$HADR_ROOT" "$HADR_ETC" "$HADR_VAR"
    echo "REMOVED $(hostname) port=$PG_PORT"
    ;;
  status)
    echo "$(hostname) pg_unit=$(systemctl is-active "$PG_UNIT" || true) patroni=$(systemctl is-active "$PATRONI_UNIT" 2>/dev/null || true) etcd=$(systemctl is-active "$ETCD_UNIT" 2>/dev/null || true) root=$([ -e "$HADR_ROOT" ] && echo yes || echo no) pre_hadr=$([ -e "$BK" ] && echo yes || echo no)"
    ;;
  *) echo "unknown subcommand $SUB" >&2; exit 2 ;;
esac

#!/usr/bin/env bash
# Usage: ops/db/patroni/revert.sh [--port 5432|5433]   (run on the Mac)
# Stops Patroni and etcd and returns the cluster to manual streaming exactly as before install.sh:
# db-main primary, conf.d synchronous_standby_names, original postgresql.auto.conf, Debian unit.
# Exit 4 = cannot revert safely (no leader or db_main cannot become leader): stop, change nothing, report.
set -euo pipefail
set +x
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source-path=SCRIPTDIR source=../common.sh
. "$HERE/../common.sh"
parse_port "$@"

node() {
  local n=$1
  shift
  cat "$HERE/../common.sh" "$HERE/node.sh" | on "$n" "sudo bash -s -- $1 $PG_PORT ${2:-}"
}
patroni_active() { on "$1" "systemctl is-active --quiet $PATRONI_UNIT"; }
pctl() { on "$1" "sudo -u postgres $HADR_ROOT/venv/bin/patronictl -c $HADR_ETC/patroni.yml $2"; }
member_field() { # json member field
  python3 -c 'import json,sys; d={r["Member"]: r for r in json.load(sys.stdin)}; print(d.get(sys.argv[1], {}).get(sys.argv[2], ""))' "$1" "$2"
}
leader_of() { python3 -c 'import json,sys; print(next((r["Member"] for r in json.load(sys.stdin) if r["Role"] == "Leader"), ""))'; }

ORDER="db-a2 db-a1"
ctl=""
for n in $DB_NODES; do if patroni_active "$n"; then ctl=$n; break; fi; done
if [ -n "$ctl" ]; then
  json=$(pctl "$ctl" "list -f json")
  leader=$(printf '%s' "$json" | leader_of)
  [ -n "$leader" ] || die "no Patroni leader; manual decision needed (rollback-failure rule)" 4
  if [ "$leader" != db_main ]; then
    db_main_role=$(printf '%s' "$json" | member_field db_main Role)
    if [ "$db_main_role" != "Sync Standby" ]; then
      pctl "$ctl" "edit-config --force -s synchronous_mode=false" \
        || die "cannot disable synchronous_mode before switchover to db_main" 4
      log "SYNC_MODE_OFF_FOR_SWITCHOVER"
      sync_mode_off=false
      for _ in $(seq 1 30); do
        conf=$(pctl "$ctl" "show-config") \
          || die "cannot read Patroni configuration while waiting for synchronous_mode=false" 4
        if printf '%s\n' "$conf" | grep -Eq '^[[:space:]]*synchronous_mode:[[:space:]]*false[[:space:]]*$'; then
          sync_mode_off=true
          break
        fi
        sleep 1
      done
      [ "$sync_mode_off" = true ] \
        || die "timed out after 30 seconds waiting for synchronous_mode=false before switchover to db_main" 4
    fi
    log "switchover $leader -> db_main"
    pctl "$ctl" "switchover --candidate db_main --force" || die "switchover to db_main failed" 4
    for _ in $(seq 1 60); do
      json=$(pctl "$ctl" "list -f json")
      [ "$(printf '%s' "$json" | member_field db_main Role)" = Leader ] && [ "$(printf '%s' "$json" | member_field db_main State)" = running ] && break
      sleep 1
    done
    [ "$(printf '%s' "$json" | member_field db_main Role)" = Leader ] || die "db_main did not become leader" 4
  fi
  printf '%s\n' "$json"
  if [ "$(printf '%s' "$json" | member_field db_a2 Role)" = "Sync Standby" ]; then ORDER="db-a1 db-a2"; fi
else
  for n in $DB_NODES; do
    if node "$n" status | grep -q 'pre_hadr=yes'; then
      die "Patroni is down on every node but $n is not handed back; leader unknown (rollback-failure rule)" 4
    fi
  done
fi
for n in $ORDER; do node "$n" handback replica; done
node db-main handback primary
cat "$HERE/../common.sh" "$HERE/node.sh" | on "$B2_NODE" "sudo bash -s -- b2-revert $PG_PORT"
for n in $DB_NODES; do node "$n" remove; done

sync=$(on db-main "sudo -u postgres psql -p $PG_PORT -XAtc 'show synchronous_standby_names'")
[ "$sync" = "ANY 1 (db_a1, db_a2)" ] || die "synchronous_standby_names is '$sync'" 4
for _ in $(seq 1 60); do
  rep=$(on db-main "sudo -u postgres psql -p $PG_PORT -XAtc \"select string_agg(application_name||':'||state||':'||sync_state, ',' order by application_name) from pg_stat_replication\"")
  [ "$rep" = "db_a1:streaming:quorum,db_a2:streaming:quorum,db_b2:streaming:async" ] && break
  sleep 2
done
[ "$rep" = "db_a1:streaming:quorum,db_a2:streaming:quorum,db_b2:streaming:async" ] || die "replication state is '$rep'" 4
log "REVERT_OK port=$PG_PORT sync='$sync' replication=$rep"

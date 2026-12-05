#!/usr/bin/env bash
# Usage: ops/db/snapshot.sh [--port 5432|5433]   (run on the Mac; read-only)
# Prints a secret-free, timeline-free state summary of the A cluster and the db_b2 node. Two snapshots of the
# same state are byte-identical, so `diff` proves a revert returned to the earlier state.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source-path=SCRIPTDIR source=common.sh
. "$HERE/common.sh"
parse_port "$@"
q() { on "$1" "sudo -u postgres psql -p $2 -XAt -F'|' -c \"$3\""; }
for n in $DB_NODES; do
  echo "== $n port=$PG_PORT"
  on "$n" "sudo sha256sum $ETC_DIR/pg_hba.conf $PGDATA/postgresql.auto.conf $ETC_DIR/postgresql.conf $ETC_DIR/conf.d/* | sed 's|  | |'"
  on "$n" "sudo ls -1 $PGDATA | grep -vE '^(postmaster\.pid|postmaster\.opts)\$' | tr '\n' ' '; echo"
  echo "unit=$(on "$n" "systemctl is-active $PG_UNIT" || true) patroni=$(on "$n" "systemctl is-active $PATRONI_UNIT" || true) etcd=$(on "$n" "systemctl is-active $ETCD_UNIT" || true)"
  echo "hadr_dirs=$(on "$n" "ls -d $HADR_ROOT $HADR_ETC $HADR_VAR 2>/dev/null | tr '\n' ' '" || true)"
  echo "listen=$(on "$n" "ss -ltnH | awk '{print \$4}' | grep -E ':($PG_PORT|$ETCD_CLIENT|$ETCD_PEER|$REST_PORT)\$' | sort -u | tr '\n' ' '" || true)"
  q "$n" "$PG_PORT" "select 'recovery='||pg_is_in_recovery(), 'sync='||current_setting('synchronous_standby_names'), 'cluster_name='||current_setting('cluster_name')"
  q "$n" "$PG_PORT" "select 'slot', slot_name, slot_type from pg_replication_slots order by slot_name"
  q "$n" "$PG_PORT" "select 'rep', application_name, client_addr, state, sync_state from pg_stat_replication order by application_name"
  q "$n" "$PG_PORT" "select 'walrcv', status, sender_host, sender_port, slot_name from pg_stat_wal_receiver"
done
echo "== $B2_NODE port=$B2_PORT (db_b2)"
on "$B2_NODE" "sudo sha256sum $B2_PGDATA/postgresql.auto.conf | sed 's|  | |'"
q "$B2_NODE" "$B2_PORT" "select 'walrcv', status, sender_host, sender_port, slot_name from pg_stat_wal_receiver"

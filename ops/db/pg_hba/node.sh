#!/usr/bin/env bash
# Runs ON a DB VM as root, fed through stdin by apply.sh / revert.sh:
#   ssh db-X 'sudo bash -s -- apply|revert|check PORT ETC_DIR' < node.sh
set -euo pipefail
ACTION=$1
PORT=$2
ETC_DIR=$3
HBA=$ETC_DIR/pg_hba.conf
BACKUP=$HBA.pre-hadr
BEGIN='# BEGIN jammy-hadr pg_hba (ops/db/pg_hba/apply.sh)'
END='# END jammy-hadr pg_hba'

block() {
  cat <<'BLOCK'
# BEGIN jammy-hadr pg_hba (ops/db/pg_hba/apply.sh)
host    jammy        jammy_writer  10.11.0.0/16   scram-sha-256
host    replication  replicator    10.11.11.1/32  scram-sha-256
host    replication  replicator    10.11.21.1/32  scram-sha-256
host    replication  replicator    10.11.31.1/32  scram-sha-256
hostssl replication  replicator    10.21.22.1/32  scram-sha-256
hostssl postgres     postgres      10.11.11.1/32  trust
hostssl postgres     postgres      10.11.21.1/32  trust
hostssl postgres     postgres      10.11.31.1/32  trust
# END jammy-hadr pg_hba
BLOCK
}

psql_port() { runuser -u postgres -- psql -p "$PORT" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }

file_errors() { psql_port "select count(*) from pg_hba_file_rules where error is not null"; }

current_block() { sed -n "/^${BEGIN//\//\\/}\$/,/^${END//\//\\/}\$/p" "$HBA"; }

without_block() { sed "/^${BEGIN//\//\\/}\$/,/^${END//\//\\/}\$/d" "$HBA"; }

case "$ACTION" in
  apply)
    if grep -qxF "$BEGIN" "$HBA"; then
      if [ "$(current_block)" = "$(block)" ]; then echo "ALREADY_APPLIED $HBA"; exit 0; fi
      echo "BLOCK_DIFFERS $HBA" >&2; exit 3
    fi
    [ ! -e "$BACKUP" ] || { echo "STALE_BACKUP $BACKUP" >&2; exit 3; }
    cp -p "$HBA" "$BACKUP"
    block >> "$HBA"
    if [ "$(file_errors)" != "0" ]; then
      cp -p "$BACKUP" "$HBA"; rm -f "$BACKUP"
      echo "HBA_ERRORS restored $HBA" >&2; exit 4
    fi
    psql_port "select pg_reload_conf()" >/dev/null
    echo "APPLIED $HBA"
    ;;
  revert)
    if ! grep -qxF "$BEGIN" "$HBA"; then
      [ ! -e "$BACKUP" ] || { echo "BACKUP_WITHOUT_BLOCK $BACKUP" >&2; exit 3; }
      echo "NOT_APPLIED $HBA"; exit 0
    fi
    [ -e "$BACKUP" ] || { echo "MISSING_BACKUP $BACKUP" >&2; exit 3; }
    if ! cmp -s <(without_block) "$BACKUP"; then echo "HBA_CHANGED_OUTSIDE_BLOCK $HBA" >&2; exit 3; fi
    cp -p "$BACKUP" "$HBA"
    rm -f "$BACKUP"
    [ "$(file_errors)" = "0" ] || { echo "HBA_ERRORS after revert $HBA" >&2; exit 4; }
    psql_port "select pg_reload_conf()" >/dev/null
    echo "REVERTED $HBA"
    ;;
  check)
    n=$(grep -cxF "$BEGIN" "$HBA" || true)
    rules=$(psql_port "select count(*) from pg_hba_file_rules where error is null")
    echo "BLOCKS=$n BACKUP=$([ -e "$BACKUP" ] && echo yes || echo no) RULES=$rules SHA256=$(sha256sum "$HBA" | cut -d' ' -f1)"
    ;;
  *) echo "unknown action $ACTION" >&2; exit 2 ;;
esac

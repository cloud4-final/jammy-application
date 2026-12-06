#!/usr/bin/env bash
# Usage: ops/db/isolated/build-5433.sh   (run on the Mac; Task 8 Step 1)
# Builds the temporary manual-streaming PostgreSQL 17 cluster: db-main/db-a1/db-a2 port 5433 (ANY 1 (db_a1, db_a2))
# and the db_b2 simulation on db-a2 port 5434. Secrets: ~/.cache/jammy-hadr-5433/secrets.env (0600, never in git).
set -euo pipefail
set +x
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source-path=SCRIPTDIR source=../common.sh
. "$HERE/../common.sh"
SECRETS_DIR=$HOME/.cache/jammy-hadr-5433
[ ! -e "$SECRETS_DIR" ] || die "$SECRETS_DIR exists: run destroy-5433.sh first" 3
check_temp_conf_dir() {
  local n=$1 cluster=$2 path state
  path=/etc/postgresql/17/$cluster
  state=$(on "$n" "if [ -e '$path' ]; then printf EXISTS; else printf ABSENT; fi") \
    || die "could not inspect temporary config directory $path on $n" 3
  case "$state" in
    ABSENT) ;;
    EXISTS) die "TEMP_CONFIG_DIR_EXISTS $path on $n; run destroy-5433.sh first" 3 ;;
    *) die "unexpected config directory state '$state' for $path on $n" 3 ;;
  esac
}
for n in $DB_NODES; do check_temp_conf_dir "$n" hadr5433; done
check_temp_conf_dir db-a2 hadr5434
umask 077
mkdir -p "$SECRETS_DIR"
REPL_PW=$(openssl rand -hex 24)
WRITER_PW=$(openssl rand -hex 24)
printf 'REPL_PW=%s\nWRITER_PW=%s\n' "$REPL_PW" "$WRITER_PW" > "$SECRETS_DIR/secrets.env"
nodes5433() { cat "$HERE/../common.sh" "$HERE/node5433.sh" | on "$1" "sudo bash -s -- $2 $3 $4 ${5:-}"; }
put_pass() {
  printf '*:*:*:replicator:%s\n' "$REPL_PW" | on "$1" "sudo install -o postgres -g postgres -m 0600 /dev/stdin /var/lib/postgresql/.pgpass-hadr5433"
}
for n in $DB_NODES; do put_pass "$n"; done
printf '%s' "$WRITER_PW" | on db-main "sudo install -o postgres -g postgres -m 0600 /dev/stdin /var/lib/postgresql/.writerpw-hadr5433"
nodes5433 db-main primary hadr5433 5433 db_main
nodes5433 db-a1 standby hadr5433 5433 db_a1
nodes5433 db-a2 standby hadr5433 5433 db_a2
nodes5433 db-a2 standby hadr5434 5434 db_b2
for n in $DB_NODES; do nodes5433 "$n" drop-pass hadr5433 5433; done
rep=""
for _ in $(seq 1 30); do
  rep=$(on db-main "sudo -u postgres psql -p 5433 -XAtc \"select string_agg(application_name||':'||state||':'||sync_state, ',' order by application_name) from pg_stat_replication\"")
  [ "$rep" = "db_a1:streaming:quorum,db_a2:streaming:quorum,db_b2:streaming:async" ] && break
  sleep 2
done
[ "$rep" = "db_a1:streaming:quorum,db_a2:streaming:quorum,db_b2:streaming:async" ] || die "replication state '$rep'" 4
log "BUILD_OK replication=$rep"

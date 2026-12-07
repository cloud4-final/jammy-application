#!/usr/bin/env bash
# Usage: ops/db/isolated/destroy-5433.sh   (run on the Mac; Task 8 Step 9)
# Removes the temporary 5433/5434 clusters, writer files on app-main and the Mac secrets. Refuses while
# Patroni 5433 is installed. Never touches the 5432 cluster.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source-path=SCRIPTDIR source=../common.sh
. "$HERE/../common.sh"
hadr_port_vars 5433
for n in $DB_NODES; do
  if on "$n" "test -e /etc/systemd/system/$PATRONI_UNIT -o -e $HADR_ROOT"; then
    die "Patroni 5433 still installed on $n: run ops/db/patroni/revert.sh --port 5433 first" 3
  fi
done
nodes5433() { cat "$HERE/../common.sh" "$HERE/node5433.sh" | on "$1" "sudo bash -s -- $2 $3 $4"; }
nodes5433 db-a2 destroy hadr5434 5434
for n in $DB_NODES; do nodes5433 "$n" destroy hadr5433 5433; done
on app-main "rm -rf \$HOME/hadr-task08"
rm -rf "$HOME/.cache/jammy-hadr-5433"
log "DESTROY_OK"

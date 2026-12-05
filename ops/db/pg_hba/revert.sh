#!/usr/bin/env bash
# Usage: ops/db/pg_hba/revert.sh [--port 5432|5433]   (run on the Mac)
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source-path=SCRIPTDIR source=../common.sh
. "$HERE/../common.sh"
parse_port "$@"
rc=0
for n in $DB_NODES; do
  log "pg_hba revert port=$PG_PORT node=$n"
  if ! on "$n" "sudo bash -s -- revert $PG_PORT $ETC_DIR" < "$HERE/node.sh"; then
    log "pg_hba revert FAILED on $n"; rc=1; break
  fi
done
for n in $DB_NODES; do
  printf '%s ' "$n"; on "$n" "sudo bash -s -- check $PG_PORT $ETC_DIR" < "$HERE/node.sh"
done
exit "$rc"

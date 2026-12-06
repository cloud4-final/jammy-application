#!/usr/bin/env bash
set -euo pipefail

if [[ ! -f "$PGDATA/PG_VERSION" ]]; then
  pg_basebackup -h pg-a -U jammy -D "$PGDATA" -X stream -R
fi

exec "$@"

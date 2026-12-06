#!/usr/bin/env bash
set -euo pipefail

if [[ $(id -u) -eq 0 ]]; then
  mkdir -p "$PGDATA"
  chown postgres:postgres "$PGDATA"
  chmod 700 "$PGDATA"
  exec gosu postgres "$0" "$@"
fi

if [[ ! -f "$PGDATA/PG_VERSION" ]]; then
  pg_basebackup -h pg-a -U jammy -D "$PGDATA" -X stream -R
fi

exec "$@"

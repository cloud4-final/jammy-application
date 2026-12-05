#!/usr/bin/env bash
# Usage: ops/db/isolated/dsn-5433.sh | ssh app-main '~/hadr-task08/hadrwriter ...'   (run on the Mac)
# Prints the multi-host writer DSN of the temporary cluster. Refuses to print to a terminal.
set -euo pipefail
set +x
[ -t 1 ] && { echo "stdout is a terminal: pipe into ssh" >&2; exit 2; }
# shellcheck disable=SC1091
. "$HOME/.cache/jammy-hadr-5433/secrets.env"
printf 'postgres://jammy_writer:%s@10.11.11.1:5433,10.11.21.1:5433,10.11.31.1:5433/jammy?sslmode=disable&target_session_attrs=read-write&connect_timeout=3\n' "$WRITER_PW"

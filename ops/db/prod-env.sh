#!/usr/bin/env bash
# Usage: ops/db/prod-env.sh dsn|hmac   (run on the Mac; prints to stdout for a pipe only, never to a file or log)
#   dsn:  production DATABASE_URL with hosts replaced by 10.11.11.1:5432,10.11.21.1:5432,10.11.31.1:5432 and
#         target_session_attrs=read-write, connect_timeout=2 (app-main cannot resolve db-main/db-a1/db-a2).
#   hmac: two lines, key id and secret, from HMAC_KEYS (JSON object) for loadtest/k3s/control_probe.py.
# Pipe directly into `ssh app-main ...`. Do not redirect to a file, do not run with set -x.
set -euo pipefail
set +x
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source-path=SCRIPTDIR source=common.sh
. "$HERE/common.sh"
[ -t 1 ] && die "stdout is a terminal: pipe the output into ssh instead" 2
secret() { on cp-main "sudo k3s kubectl -n jammy get secret jammy-platform-secrets -o jsonpath='{.data.$1}'"; }
case "${1:-}" in
  dsn)
    secret DATABASE_URL | python3 -c '
import base64, sys
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode
u = urlsplit(base64.b64decode(sys.stdin.read()).decode().strip())
userinfo = u.netloc.rsplit("@", 1)[0]
q = dict(parse_qsl(u.query))
q["target_session_attrs"] = "read-write"
q["connect_timeout"] = "2"
netloc = userinfo + "@10.11.11.1:5432,10.11.21.1:5432,10.11.31.1:5432"
print(urlunsplit((u.scheme, netloc, u.path, urlencode(q), "")))'
    ;;
  hmac)
    secret HMAC_KEYS | python3 -c '
import base64, json, sys
keys = json.loads(base64.b64decode(sys.stdin.read()))
kid = sorted(keys)[0]
print(kid)
print(keys[kid])'
    ;;
  *) die "usage: prod-env.sh dsn|hmac" 2 ;;
esac

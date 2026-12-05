#!/usr/bin/env bash
# Usage: ops/redact.sh < in > out
# Masks internal IPv4 addresses (10/8, 172.16/12, 192.168/16, 100.64/10) as
# <ip> and site host names (jammy-main|a1|a2|b1|b2, cp|app|js|db|s3-main|a1|a2|b1|b2,
# cloud-devbox01) as <host>. Used only before sending text to opencode.
set -euo pipefail
exec perl -pe '
    s{\b(?:10\.\d{1,3}\.\d{1,3}|192\.168\.\d{1,3}|172\.(?:1[6-9]|2\d|3[01])\.\d{1,3}|100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3})\.\d{1,3}\b}{<ip>}g;
    s{\b(?:jammy-(?:main|a1|a2|b1|b2)|(?:cp|app|js|db|s3)-(?:main|a1|a2|b1|b2)|cloud-devbox01)\b}{<host>}g;
'

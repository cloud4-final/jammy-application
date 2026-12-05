#!/usr/bin/env bash
set -euo pipefail

redact=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)/redact.sh

check() {
    local description=$1 input=$2 expected=$3 actual
    actual=$(printf '%s\n' "$input" | "$redact")
    if [[ $actual != "$expected" ]]; then
        printf 'FAIL %s\nexpected: %s\nactual: %s\n' "$description" "$expected" "$actual" >&2
        exit 1
    fi
    printf 'PASS %s\n' "$description"
}

check 'masks 10/8' 'leader 10.11.10.4:7422 cidr 10.42.0.0/16' 'leader <ip>:7422 cidr <ip>/16'
check 'masks 192.168/16 and 172.16/12' 'a 192.168.56.101 b 172.31.0.9 c 172.15.0.1' 'a <ip> b <ip> c 172.15.0.1'
check 'masks 100.64/10 only' 'ts 100.101.2.3 pub 100.200.1.1' 'ts <ip> pub 100.200.1.1'
check 'keeps public and version numbers' 'v1.37.2 8.8.8.8 2.15.3' 'v1.37.2 8.8.8.8 2.15.3'
check 'masks host names' 'jammy-main js-a2 db-b2 app-main cp-main-b178f90f s3-main cloud-devbox01' '<host> <host> <host> <host> <host>-b178f90f <host> <host>'
check 'keeps release, stream and site names' 'jammy-platform control-jammy-a raw-a1 siteId: jammy-a db_b2' 'jammy-platform control-jammy-a raw-a1 siteId: jammy-a db_b2'

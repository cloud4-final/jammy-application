#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../lib.sh
source "$here/../lib.sh"

check() {
    local description=$1 expected=$2 actual=$3
    if [[ $actual != "$expected" ]]; then
        printf 'FAIL %s\nexpected:\n%s\nactual:\n%s\n' "$description" "$expected" "$actual" >&2
        exit 1
    fi
    printf 'PASS %s\n' "$description"
}

check 'redact_text masks URL credentials' \
    'url: nats://REDACTED@10.0.0.1:4222' \
    "$(printf 'url: nats://app:pw1@10.0.0.1:4222\n' | redact_text)"
check 'redact_text masks token keys' \
    "$(printf 'token: REDACTED\nagent-token: REDACTED\ntoken-file: REDACTED')" \
    "$(printf 'token: K10abc::server:xyz\nagent-token: zzz\ntoken-file: /etc/rancher/k3s/join-token\n' | redact_text)"
check 'redact_text replaces password, secret and key= lines keeping indentation' \
    "$(printf 'REDACTED-LINE\n  REDACTED-LINE\n    REDACTED-LINE\n  - REDACTED-LINE\nnode-ip: 10.0.0.1')" \
    "$(printf "primary_conninfo = 'user=r password=p host=x'\n  existingSecret: jammy-platform-secrets\n    natsUrlSecretKey: NATS_URL_A1\n  - repo1-s3-key=abc\nnode-ip: 10.0.0.1\n" | redact_text)"
check 'redact_text output passes the Step 1 grep' '0' \
    "$(printf 'Password: x\nSECRET=y\nssl_key=z\nkey=w\n' | redact_text | grep -ciE 'password|secret|key=' || true)"

check 'redact_json masks matching keys and string values' \
    '{"REDACTEDName":"x","a":"REDACTED","n":5}' \
    "$(echo '{"secretName":"x","a":"user password=y","n":5}' | redact_json | jq -c .)"

check 'strip_conf drops comments and blank lines and collapses spaces' \
    "$(printf 'local all postgres peer\nhost all all 10.0.0.0/8 scram-sha-256')" \
    "$(printf '# comment\n\nlocal   all   postgres   peer\n   # indented comment\nhost all all 10.0.0.0/8    scram-sha-256\n' | strip_conf)"
check 'strip_conf on a comment-only file is empty' '' "$(printf '# only\n' | strip_conf)"

stream='{"created":"2026-11-26T03:00:00Z","ts":"2026-12-05T00:00:00Z","config":{"name":"raw-a1","discard":"new","num_replicas":3},"state":{"messages":9,"last_seq":99},"cluster":{"name":"jammy-a","raft_group":"S-R3F-x","leader":"js-a1","leader_since":"2026-12-04T07:02:05Z","replicas":[{"name":"js-main","current":true,"active":1},{"name":"js-a2","current":true,"active":2}]}}'
check 'norm_nats_streams keeps config and peer set, drops state, leader and timestamps' \
    '{"raw-a1":{"created":"2026-11-26T03:00:00Z","config":{"name":"raw-a1","discard":"new","num_replicas":3},"cluster":{"name":"jammy-a","raft_group":"S-R3F-x","peers":["js-a1","js-a2","js-main"]}}}' \
    "$(printf '%s\n' "$stream" | norm_nats_streams | jq -c .)"
moved=$(printf '%s\n' "$stream" | jq -c '.cluster.leader = "js-main" | .cluster.replicas = [{"name":"js-a1"},{"name":"js-a2"}] | .state.messages = 1 | .ts = "x"')
check 'norm_nats_streams ignores a leader change' \
    "$(printf '%s\n' "$stream" | norm_nats_streams | jq -c .)" \
    "$(printf '%s\n' "$moved" | norm_nats_streams | jq -c .)"

pgbr='[{"name":"jammy","cipher":"mixed","status":{"code":0,"message":"ok","lock":{"backup":{"held":true}}},"repo":[{"key":1,"cipher":"none","status":{"code":0,"message":"ok"}}],"db":[{"id":1,"system-id":7709013892245998930,"version":"17"}],"backup":[{"label":"20261205-010000F"}],"archive":[{"max":"000000010000000600000041"}]}]'
check 'norm_pgbackrest drops backup list, archive range and lock' \
    '[{"name":"jammy","cipher":"mixed","status":{"code":0,"message":"ok"},"repo":[{"key":1,"cipher":"none","status":{"code":0,"message":"ok"}}],"db":[{"id":1,"system-id":7709013892245998930,"version":"17"}]}]' \
    "$(echo "$pgbr" | norm_pgbackrest | jq -c .)"

check 'norm_etcd_members drops IDs and sorts by name' \
    '[{"name":"a","peerURLs":["p1"],"clientURLs":["c1"]},{"name":"b","peerURLs":["p2"],"clientURLs":["c2"]}]' \
    "$(echo '{"members":[{"ID":2,"name":"b","peerURLs":["p2"],"clientURLs":["c2"]},{"ID":1,"name":"a","peerURLs":["p1"],"clientURLs":["c1"]}]}' | norm_etcd_members | jq -c .)"

check 'hosts_state_entry builds the host object' \
    '{"db-main":{"reachable":true,"files":["d .ssh","f .bashrc"],"procs":["postgres"],"listen":["tcp 0.0.0.0:5432"]}}' \
    "$(printf '## files\nd .ssh\nf .bashrc\n## procs\npostgres\n## listen\ntcp 0.0.0.0:5432\n' | hosts_state_entry db-main | jq -c .)"
check 'hosts_state_entry keeps empty sections as empty arrays' \
    '{"h":{"reachable":true,"files":[],"procs":[],"listen":[]}}' \
    "$(printf '## files\n## procs\n## listen\n' | hosts_state_entry h | jq -c .)"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
printf '# comment\nnats-streams.json\t^[[:space:]]*"discard": \nsite-b.txt\t^jammy jammy-platform \n' > "$tmp/except.tsv"
check 'apply_exceptions removes listed lines for the named file only' \
    "$(printf '  "name": "raw-a1",\n  "num_replicas": 3')" \
    "$(printf '  "discard": "old",\n  "name": "raw-a1",\n  "num_replicas": 3\n' | apply_exceptions "$tmp/except.tsv" nats-streams.json)"
check 'apply_exceptions leaves other files unchanged' \
    '  "discard": "old",' \
    "$(printf '  "discard": "old",\n' | apply_exceptions "$tmp/except.tsv" pg-settings.txt)"
check 'apply_exceptions without a file passes input through' 'x' "$(echo x | apply_exceptions '' any)"

#!/usr/bin/env bash
# Usage: ops/nats/test-discard.sh old|new
# Sets discard on raw-a1 and raw-a2 only (U22 test mode), then verifies for
# each stream: discard == target; num_replicas, max_bytes, max_age equal the
# baseline nats-streams.json; every other config field equals its value
# before the edit. Live: runs the nats CLI on js-main as root with the admin
# password read from /etc/nats/secret/admin into the environment (never argv,
# never printed). Rehearsal: NATS_LOCAL_URL=nats://127.0.0.1:14222 runs the
# local nats CLI against that URL without credentials.
# Exit: 0 verified, 1 verification failed (REVERT line printed), 2 usage.
set -euo pipefail

target=${1:-}
case $target in
    old | new) ;;
    *)
        echo 'usage: test-discard.sh old|new' >&2
        exit 2
        ;;
esac
baseline=${BASELINE_DIR:-/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/baseline}/nats-streams.json
if [[ ! -f $baseline ]]; then
    echo "test-discard.sh: baseline not found: $baseline" >&2
    exit 2
fi
NATS_HOST=${NATS_HOST:-js-main}
streams=(raw-a1 raw-a2)

nats_run() {
    local arg
    for arg in "$@"; do
        if [[ ! $arg =~ ^[A-Za-z0-9._=-]+$ ]]; then
            echo "test-discard.sh: refusing argument $arg" >&2
            exit 2
        fi
    done
    if [[ -n ${NATS_LOCAL_URL:-} ]]; then
        nats --server "$NATS_LOCAL_URL" "$@"
    else
        # Arguments are validated above, so joining them with spaces is safe.
        ssh -o BatchMode=yes -o ConnectTimeout=8 "$NATS_HOST" "sudo -n bash -s -- $*" <<'REMOTE'
set -euo pipefail
export NATS_URL=nats://127.0.0.1:4222 NATS_USER=admin
NATS_PASSWORD=$(cat /etc/nats/secret/admin)
export NATS_PASSWORD
nats "$@"
REMOTE
    fi
}

stream_config() {
    nats_run stream info "$1" --json | jq -c .config
}

failed=0
revert=''
for s in "${streams[@]}"; do
    before=$(stream_config "$s")
    previous=$(jq -r .discard <<< "$before")
    if [[ $previous != "$target" ]]; then
        nats_run stream edit "$s" "--discard=$target" -f >&2
        revert=$previous
    fi
    after=$(stream_config "$s")
    ok=1
    [[ $(jq -r .discard <<< "$after") == "$target" ]] || ok=0
    for field in num_replicas max_bytes max_age; do
        want=$(jq -r --arg s "$s" --arg f "$field" '.[$s].config[$f]' "$baseline")
        got=$(jq -r --arg f "$field" '.[$f]' <<< "$after")
        [[ $got == "$want" ]] || ok=0
    done
    same=$(jq -n --argjson a "$before" --argjson b "$after" '($a | del(.discard)) == ($b | del(.discard))')
    [[ $same == true ]] || ok=0
    printf 'RESULT %s discard=%s num_replicas=%s max_bytes=%s max_age=%s other_fields_unchanged=%s %s\n' \
        "$s" "$(jq -r .discard <<< "$after")" "$(jq -r .num_replicas <<< "$after")" \
        "$(jq -r .max_bytes <<< "$after")" "$(jq -r .max_age <<< "$after")" "$same" \
        "$( ((ok)) && echo OK || echo FAIL)"
    ((ok)) || failed=1
done

if ((failed)); then
    echo "REVERT: ops/nats/test-discard.sh ${revert:-$([[ $target == old ]] && echo new || echo old)}"
    exit 1
fi
echo "test-discard.sh: raw-a1 raw-a2 discard=$target verified"

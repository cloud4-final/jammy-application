#!/usr/bin/env bash
# Isolated rehearsal of ops/nats/test-discard.sh (U24): run old, revert new,
# against a local 3-node NATS 2.15.3 cluster with raw-a1/raw-a2 copied from
# the live config. Needs docker and the nats CLI 0.5.2 on PATH.
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
script=$here/../test-discard.sh
compose=(docker compose -f "$here/compose.yml")
tmp=$(mktemp -d)
# Invoked by the EXIT trap below.
# shellcheck disable=SC2329
cleanup() {
    "${compose[@]}" down --volumes >/dev/null 2>&1 || true
    rm -rf "$tmp"
}
trap cleanup EXIT

export NATS_LOCAL_URL=nats://127.0.0.1:14222
"${compose[@]}" up -d >/dev/null
for ((i = 0; i < 60; i++)); do
    if nats --server "$NATS_LOCAL_URL" server check jetstream >/dev/null 2>&1 \
        && nats --server "$NATS_LOCAL_URL" stream add --config "$here/fixtures/raw-a1.json" >/dev/null 2>&1; then
        break
    fi
    sleep 1
done
nats --server "$NATS_LOCAL_URL" stream info raw-a1 >/dev/null
nats --server "$NATS_LOCAL_URL" stream add --config "$here/fixtures/raw-a2.json" >/dev/null

# Baseline in the collect.sh nats-streams.json schema.
mkdir -p "$tmp/baseline"
for s in raw-a1 raw-a2; do
    nats --server "$NATS_LOCAL_URL" stream info "$s" --json
done | jq -s 'map({key: .config.name, value: {config: .config}}) | from_entries' > "$tmp/baseline/nats-streams.json"
export BASELINE_DIR=$tmp/baseline

expect() {
    local rc=$1 description=$2 must=$3 out code=0
    shift 3
    out=$("$@" 2>&1) || code=$?
    if ((code != rc)) || [[ $out != *"$must"* ]]; then
        printf 'FAIL %s (exit %s, expected %s)\n%s\n' "$description" "$code" "$rc" "$out" >&2
        exit 1
    fi
    printf 'PASS %s\n' "$description"
}

discard_of() {
    nats --server "$NATS_LOCAL_URL" stream info "$1" --json | jq -r .config.discard
}

expect 2 'rejects a bad argument' 'usage:' "$script" maybe
expect 0 'old sets discard old on both streams' 'raw-a1 raw-a2 discard=old verified' "$script" old
[[ $(discard_of raw-a1) == old && $(discard_of raw-a2) == old ]] || { echo 'FAIL discard not old' >&2; exit 1; }
echo 'PASS both streams report discard old'
expect 0 'old again is idempotent' 'RESULT raw-a1 discard=old num_replicas=3 max_bytes=5368709120 max_age=21600000000000 other_fields_unchanged=true OK' "$script" old
expect 0 'new reverts both streams' 'raw-a1 raw-a2 discard=new verified' "$script" new
[[ $(discard_of raw-a1) == new && $(discard_of raw-a2) == new ]] || { echo 'FAIL discard not new' >&2; exit 1; }
echo 'PASS both streams report discard new'

jq '.["raw-a2"].config.max_bytes = 1' "$tmp/baseline/nats-streams.json" > "$tmp/bad.json"
mkdir -p "$tmp/bad"
mv "$tmp/bad.json" "$tmp/bad/nats-streams.json"
BASELINE_DIR=$tmp/bad expect 1 'baseline mismatch fails and prints the revert' 'REVERT: ops/nats/test-discard.sh new' "$script" old
"$script" new >/dev/null 2>&1
echo 'PASS rehearsal reverted'

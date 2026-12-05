#!/usr/bin/env bash
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
compare=$here/../compare.sh
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# Fake collector: copies $FAKE_SRC to the out dir, or fails when FAKE_FAIL=1.
cat > "$tmp/fake-collect.sh" <<'FAKE'
#!/usr/bin/env bash
set -euo pipefail
[[ ${FAKE_FAIL:-0} == 1 ]] && exit 4
mkdir -p "$1"
cp -R "$FAKE_SRC/." "$1/"
FAKE
chmod +x "$tmp/fake-collect.sh"
export COLLECT_CMD=$tmp/fake-collect.sh

mkdir -p "$tmp/base/k3s-config"
printf '{\n  "discard": "new",\n  "num_replicas": 3\n}\n' > "$tmp/base/nats-streams.json"
printf 'cluster-init: true\n' > "$tmp/base/k3s-config/cp-main.yaml"

run() {
    local expected_rc=$1 description=$2 must_contain=$3 rc=0 output
    shift 3
    output=$("$compare" "$@" 2>&1) || rc=$?
    if ((rc != expected_rc)); then
        printf 'FAIL %s: exit %s, expected %s\n%s\n' "$description" "$rc" "$expected_rc" "$output" >&2
        exit 1
    fi
    if [[ $output != *"$must_contain"* ]]; then
        printf 'FAIL %s: output lacks %s\n%s\n' "$description" "$must_contain" "$output" >&2
        exit 1
    fi
    printf 'PASS %s\n' "$description"
}

cp -R "$tmp/base" "$tmp/same"
FAKE_SRC=$tmp/same run 0 'identical state exits 0' 'compare.sh: no differences' "$tmp/base"

cp -R "$tmp/base" "$tmp/changed"
printf '{\n  "discard": "old",\n  "num_replicas": 3\n}\n' > "$tmp/changed/nats-streams.json"
FAKE_SRC=$tmp/changed run 1 'changed line exits 1 and prints it' '+  "discard": "old",' "$tmp/base"

printf 'nats-streams.json\t^[[:space:]]*"discard": \n' > "$tmp/except.tsv"
FAKE_SRC=$tmp/changed run 0 'exception hides the listed change' 'compare.sh: no differences' --except "$tmp/except.tsv" "$tmp/base"

cp -R "$tmp/base" "$tmp/missing"
rm "$tmp/missing/k3s-config/cp-main.yaml"
FAKE_SRC=$tmp/missing run 1 'missing file exits 1' 'ONLY IN BASELINE: k3s-config/cp-main.yaml' "$tmp/base"

cp -R "$tmp/base" "$tmp/extra"
printf 'x\n' > "$tmp/extra/new.txt"
FAKE_SRC=$tmp/extra run 1 'new file exits 1' 'ONLY IN CURRENT: new.txt' "$tmp/base"

FAKE_SRC=$tmp/same FAKE_FAIL=1 run 2 'collection failure exits 2' 'compare.sh: collection failed' "$tmp/base"
FAKE_SRC=$tmp/same run 2 'missing exceptions file exits 2' 'exceptions file not found' --except "$tmp/nope.tsv" "$tmp/base"
FAKE_SRC=$tmp/same run 2 'missing baseline dir exits 2' 'usage:' "$tmp/nope"

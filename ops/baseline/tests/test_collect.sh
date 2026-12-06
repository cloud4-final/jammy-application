#!/usr/bin/env bash
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
collect=$here/../collect.sh
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

mkdir -p "$tmp/bin" "$tmp/out"
cat > "$tmp/bin/kubectl" <<'STUB'
#!/usr/bin/env bash
exit 1
STUB
cat > "$tmp/bin/ssh" <<'STUB'
#!/usr/bin/env bash
printf 'called\n' >> "$SSH_MARKER"
exit 0
STUB
chmod +x "$tmp/bin/kubectl" "$tmp/bin/ssh"

rc=0
PATH="$tmp/bin:$PATH" \
KUBECONFIG_A="$tmp/nonexistent-kubeconfig" \
SSH_MARKER="$tmp/ssh-called" \
    "$collect" "$tmp/out" >"$tmp/stdout" 2>"$tmp/stderr" || rc=$?

check() {
    local description=$1 expected=$2 actual=$3
    if [[ $actual != "$expected" ]]; then
        printf 'FAIL %s\nexpected:\n%s\nactual:\n%s\n' "$description" "$expected" "$actual" >&2
        exit 1
    fi
    printf 'PASS %s\n' "$description"
}

check 'collect.sh exits 4 when site A API is unreachable' 4 "$rc"
if ! grep -Fq 'collect.sh: site A API unreachable with KUBECONFIG_A=' "$tmp/stderr"; then
    printf 'FAIL collect.sh reports an unreachable site A API\nactual:\n%s\n' "$(cat "$tmp/stderr")" >&2
    exit 1
fi
printf 'PASS collect.sh reports an unreachable site A API\n'
if [[ -e $tmp/ssh-called ]]; then
    printf 'FAIL collect.sh does not start ssh\nactual: ssh marker exists\n' >&2
    exit 1
fi
printf 'PASS collect.sh does not start ssh\n'

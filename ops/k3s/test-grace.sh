#!/usr/bin/env bash
# Offline test of apply-grace.sh and revert-grace.sh. A fake ssh runs the
# remote script locally against one fake root directory per server.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/bin"

cat > "$tmp/bin/ssh" <<'FAKE'
#!/usr/bin/env bash
while [ "$1" = -o ]; do shift 2; done
host=$1
export FAKE_HOST=$host
sed "s#/etc/rancher/k3s#$FAKE_ROOT/$host#g" | sh -s
FAKE
cat > "$tmp/bin/systemctl" <<'FAKE'
#!/usr/bin/env bash
[ "$1" = restart ] || exit 0
echo "$FAKE_HOST" >> "$FAKE_ROOT/restarts"
arg=
grep -q node-monitor-grace-period=20s "$FAKE_ROOT/$FAKE_HOST/config.yaml" && arg=' --node-monitor-grace-period=20s'
echo "msg=\"Running kube-controller-manager --x=1$arg\"" > "$FAKE_ROOT/$FAKE_HOST/journal"
FAKE
cat > "$tmp/bin/journalctl" <<'FAKE'
#!/usr/bin/env bash
cat "$FAKE_ROOT/$FAKE_HOST/journal"
FAKE
cat > "$tmp/bin/k3s" <<'FAKE'
#!/usr/bin/env bash
case "$*" in
  *'--raw /readyz'*) printf ok ;;
  *'get node '*) printf True ;;
  *'get nodes'*) echo 'cp-main Ready control-plane 1d v1' ;;
esac
FAKE
cat > "$tmp/bin/wget" <<'FAKE'
#!/usr/bin/env bash
if [ "${FAKE_UNHEALTHY:-}" = "$FAKE_HOST" ]; then echo '{"health":"false"}'; else echo '{"health":"true"}'; fi
FAKE
chmod +x "$tmp"/bin/*
export PATH="$tmp/bin:$PATH" FAKE_ROOT="$tmp/root" GRACE_SETTLE_S=0 GRACE_TIMEOUT_S=2

fresh() {
  rm -rf "$FAKE_ROOT"
  local h
  for h in cp-main cp-a1 cp-a2 cp-b2; do
    mkdir -p "$FAKE_ROOT/$h"
    printf 'node-label:\n  - jammy.io/site=x\n' > "$FAKE_ROOT/$h/config.yaml"
    echo 'msg="Running kube-controller-manager --x=1"' > "$FAKE_ROOT/$h/journal"
  done
  : > "$FAKE_ROOT/restarts"
  cp "$FAKE_ROOT/cp-a1/config.yaml" "$tmp/original"
}
fail() { echo "not ok: $*"; cat "$tmp/out" 2>/dev/null; exit 1; }
run() { # run <expected exit> <name> <command...>
  local want=$1 name=$2 got=0; shift 2
  "$@" > "$tmp/out" 2>&1 || got=$?
  [ "$got" = "$want" ] || fail "$name: exit $got, want $want"
  echo "ok: $name"
}
cfg() { echo "$FAKE_ROOT/$1/config.yaml"; }
restarts() { tr '\n' ' ' < "$FAKE_ROOT/restarts"; }

fresh
run 0 'apply one server' "$here/apply-grace.sh" cp-a1
grep -qxF 'kube-controller-manager-arg: ["node-monitor-grace-period=20s"]' "$(cfg cp-a1)" || fail 'line missing'
cmp -s "$tmp/original" "$(cfg cp-a1).bak-20261205" || fail 'backup not byte-identical'
cmp -s "$tmp/original" "$(cfg cp-main)" || fail 'other server changed'
[ "$(restarts)" = 'cp-a1 ' ] || fail "restarts: $(restarts)"

run 0 'apply twice is idempotent' "$here/apply-grace.sh" cp-a1
[ "$(grep -c node-monitor "$(cfg cp-a1)")" = 1 ] || fail 'duplicate line'
[ "$(restarts)" = 'cp-a1 ' ] || fail "second apply restarted: $(restarts)"

run 0 'revert restores the original' "$here/revert-grace.sh" cp-a1
cmp -s "$tmp/original" "$(cfg cp-a1)" || fail 'config not byte-identical'
[ ! -e "$(cfg cp-a1).bak-20261205" ] || fail 'backup left behind'
[ "$(restarts)" = 'cp-a1 cp-a1 ' ] || fail "restarts: $(restarts)"

run 0 'revert twice is idempotent' "$here/revert-grace.sh" cp-a1
[ "$(restarts)" = 'cp-a1 cp-a1 ' ] || fail "second revert restarted: $(restarts)"

fresh
printf 'a: 1' > "$(cfg cp-b2)"; cp "$(cfg cp-b2)" "$tmp/noeol"
FAKE_UNHEALTHY=cp-b2 run 0 'cp-b2 skips etcd and handles missing newline' "$here/apply-grace.sh" cp-b2
[ "$(head -1 "$(cfg cp-b2)")" = 'a: 1' ] || fail 'first line damaged'
run 0 'cp-b2 revert' "$here/revert-grace.sh" cp-b2
cmp -s "$tmp/noeol" "$(cfg cp-b2)" || fail 'no-newline original not restored'

fresh
echo 'kube-controller-manager-arg: ["v=2"]' >> "$(cfg cp-a1)"; cp "$(cfg cp-a1)" "$tmp/existing"
run 1 'existing key is refused' "$here/apply-grace.sh" cp-a1
cmp -s "$tmp/existing" "$(cfg cp-a1)" || fail 'existing key clobbered'
[ -z "$(restarts)" ] || fail 'restarted after refusal'

fresh
FAKE_UNHEALTHY=cp-a2 run 1 'unhealthy etcd blocks apply before any edit' "$here/apply-grace.sh" cp-a1 cp-main
cmp -s "$tmp/original" "$(cfg cp-a1)" || fail 'edited while unhealthy'
[ -z "$(restarts)" ] || fail 'restarted while unhealthy'

fresh
run 0 'apply before broken revert' "$here/apply-grace.sh" cp-a1
FAKE_UNHEALTHY=cp-a2 run 1 'revert on unhealthy cluster still restores, then fails checks' "$here/revert-grace.sh" cp-a1
cmp -s "$tmp/original" "$(cfg cp-a1)" || fail 'revert blocked by unhealthy cluster'

run 2 'no argument' "$here/apply-grace.sh"
run 2 'unknown server' "$here/apply-grace.sh" app-a1
run 2 'docker mode needs etcd nodes' env GRACE_EXEC=docker "$here/apply-grace.sh" k3d-t9-server-0
echo 'ALL TESTS PASSED'

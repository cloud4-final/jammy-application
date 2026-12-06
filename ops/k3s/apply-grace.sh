#!/usr/bin/env bash
# Usage: apply-grace.sh <server> [<server> ...]
# Adds node-monitor-grace-period=20s to /etc/rancher/k3s/config.yaml on each
# k3s server, one server at a time: restart k3s, then check the cluster before
# touching the next server. revert-grace.sh runs this file with GRACE_MODE=revert.
# Env: GRACE_EXEC=ssh|docker (default ssh)
#      GRACE_ETCD_NODES  docker mode only: etcd server containers, space separated
#      GRACE_TIMEOUT_S (180), GRACE_SETTLE_S (30)
# Exit: 0 all checks passed, 1 a check or edit failed, 2 usage.
set -euo pipefail

MODE=${GRACE_MODE:-apply}
EXEC=${GRACE_EXEC:-ssh}
CONFIG=/etc/rancher/k3s/config.yaml
BACKUP=$CONFIG.bak-20261205
LINE='kube-controller-manager-arg: ["node-monitor-grace-period=20s"]'
FLAG='node-monitor-grace-period=20s'
TIMEOUT_S=${GRACE_TIMEOUT_S:-180}
SETTLE_S=${GRACE_SETTLE_S:-30}

die() { echo "FAIL: $*" >&2; exit 1; }
usage() { echo "$*" >&2; exit 2; }
log() { echo "$(date -u +%H:%M:%SZ) $*"; }

[ $# -ge 1 ] || usage "usage: $0 <server> [<server> ...]"
case "$MODE" in apply|revert) ;; *) usage "GRACE_MODE must be apply or revert" ;; esac
case "$EXEC" in ssh|docker) ;; *) usage "GRACE_EXEC must be ssh or docker" ;; esac
for s in "$@"; do
  case "$EXEC:$s" in
    ssh:cp-main|ssh:cp-a1|ssh:cp-a2|ssh:cp-b2) ;;
    docker:k3d-*-server-[0-9]) ;;
    *) usage "unknown server for GRACE_EXEC=$EXEC: $s" ;;
  esac
done
if [ "$EXEC" = docker ]; then
  [ -n "${GRACE_ETCD_NODES:-}" ] || usage "GRACE_ETCD_NODES must be set in docker mode"
fi

# Run a shell script (second argument) as root on the server.
node_sh() {
  if [ "$EXEC" = docker ]; then
    docker exec "$1" sh -c "$2"
  else
    printf '%s\n' "$2" | ssh -o BatchMode=yes -o ConnectTimeout=10 "$1" 'sudo -n sh -s'
  fi
}

# The k3d node image has kubectl on PATH but rejects "k3s kubectl".
if [ "$EXEC" = docker ]; then KCTL=kubectl; else KCTL="k3s kubectl"; fi
kc() { node_sh "$1" "$KCTL --request-timeout=5s $2"; }

restart_k3s() {
  if [ "$EXEC" = docker ]; then docker restart "$1" >/dev/null
  else node_sh "$1" 'systemctl restart k3s'; fi
}

# k3s log of server $1. $2 is an epoch (server clock) or empty for all.
k3s_log() {
  if [ "$EXEC" = docker ]; then
    if [ -n "$2" ]; then docker logs --since "$2" "$1" 2>&1; else docker logs "$1" 2>&1; fi
  else
    node_sh "$1" "journalctl -u k3s ${2:+--since @$2} --no-pager"
  fi
}

etcd_nodes() {
  if [ "$EXEC" = docker ]; then echo "$GRACE_ETCD_NODES"
  elif [ "$1" = cp-b2 ]; then echo ""   # single server with sqlite, no etcd
  else echo "cp-main cp-a1 cp-a2"; fi
}

# Retry "$@" every 2 s until it succeeds or TIMEOUT_S passes.
until_ok() {
  local what=$1; shift
  local end=$((SECONDS + TIMEOUT_S))
  until "$@" >/dev/null 2>&1; do
    [ $SECONDS -lt $end ] || die "$what not reached within ${TIMEOUT_S}s"
    sleep 2
  done
  log "ok: $what"
}

readyz_ok() { [ "$(kc "$1" 'get --raw /readyz')" = ok ]; }
node_ready() {
  [ "$(kc "$1" "get node $1 -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}'")" = True ]
}
all_nodes_ready() {
  local out
  out=$(kc "$1" 'get nodes --no-headers') || return 1
  [ -n "$out" ] && ! printf '%s\n' "$out" | awk '{print $2}' | grep -qv '^Ready$'
}
# k3s ships no etcdctl. /health on the local metrics port is the per-member
# equivalent of "etcdctl endpoint health".
etcd_all_healthy() {
  local n
  for n in $(etcd_nodes "$1"); do
    node_sh "$n" 'wget -qO- -T 3 http://127.0.0.1:2381/health' | grep -q '"health":"true"' || return 1
  done
}

checks() {
  local s=$1
  until_ok "$s /readyz ok" readyz_ok "$s"
  until_ok "node $s Ready" node_ready "$s"
  until_ok "all nodes Ready" all_nodes_ready "$s"
  if [ -n "$(etcd_nodes "$s")" ]; then
    until_ok "etcd endpoint health 3/3 ($(etcd_nodes "$s"))" etcd_all_healthy "$s"
  fi
}

edit_config() {
  if [ "$MODE" = apply ]; then
    node_sh "$1" "
set -e
if grep -qxF '$LINE' $CONFIG; then echo already-applied; exit 0; fi
if grep -q '^kube-controller-manager-arg' $CONFIG; then echo 'existing kube-controller-manager-arg: refuse' >&2; exit 3; fi
if [ -e $BACKUP ]; then
  cmp -s $CONFIG $BACKUP || { echo 'backup differs from config: refuse' >&2; exit 3; }
else
  cp -p $CONFIG $BACKUP
fi
if [ -n \"\$(tail -c1 $CONFIG)\" ]; then echo >> $CONFIG; fi
echo '$LINE' >> $CONFIG
echo changed"
  else
    node_sh "$1" "
set -e
if [ ! -e $BACKUP ]; then
  if grep -qF '$FLAG' $CONFIG; then echo 'no backup but flag present: refuse' >&2; exit 3; fi
  echo already-reverted; exit 0
fi
cp -p $BACKUP $CONFIG
cmp -s $BACKUP $CONFIG
rm -f $BACKUP
echo changed"
  fi
}

# True when the last kube-controller-manager start line matches MODE.
running_as_wanted() {
  local line
  line=$(k3s_log "$1" "${2:-}" | grep 'Running kube-controller-manager' | tail -1) || return 1
  [ -n "$line" ] || return 1
  case "$line" in
    *"--$FLAG"*) [ "$MODE" = apply ] ;;
    *) [ "$MODE" = revert ] ;;
  esac
}

for s in "$@"; do
  log "== $MODE $s"
  # Revert must work on a broken server, so only apply requires a healthy start.
  if [ "$MODE" = apply ]; then checks "$s"; fi
  result=$(edit_config "$s") || die "$s config edit refused"
  log "$s config: $result"
  if [ "$result" != changed ] && running_as_wanted "$s"; then
    log "$s already $MODE: no restart"
    checks "$s"
    continue
  fi
  since=$(node_sh "$s" 'date +%s') || die "$s unreachable"
  restart_k3s "$s" || die "$s k3s restart failed"
  log "$s k3s restarted"
  checks "$s"
  until_ok "$s kube-controller-manager runs as $MODE" running_as_wanted "$s" "$since"
  sleep "$SETTLE_S"
  checks "$s"   # still healthy after the settle time
  log "== done $s"
done
log "ALL OK: $MODE $*"

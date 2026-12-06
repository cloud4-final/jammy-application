#!/usr/bin/env bash
# Isolated rehearsal of ops/rollback/site-a-app.sh (U24) on k3d with a dummy
# release that has 2 revisions. One server node only: with an agent,
# NodePort traffic to the Pod on the other node failed about half the time on
# Docker Desktop, which is not what this rehearsal tests. Needs docker, k3d v5.8.3, Helm v4.3.2 ($HELM), kubectl and
# the image rancher/k3s:v1.37.2-k3s1; nodes pull nats:2.15.3 from Docker Hub.
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
script=$here/../site-a-app.sh
cluster=ha-dr-rollback-$$
tmp=$(mktemp -d)
# Invoked by the EXIT trap below.
# shellcheck disable=SC2329
cleanup() {
    k3d cluster delete "$cluster" >/dev/null 2>&1 || true
    rm -rf "$tmp"
}
trap cleanup EXIT

k3d cluster create "$cluster" --image rancher/k3s:v1.37.2-k3s1 --agents 0 --no-lb \
    -p '18080:30080@server:0:direct' --kubeconfig-update-default=false --kubeconfig-switch-context=false --wait >/dev/null
k3d kubeconfig get "$cluster" > "$tmp/kubeconfig"

export KUBECONFIG_A=$tmp/kubeconfig RELEASE=ha-dr-dummy NAMESPACE=ha-dr-dummy
export HELM=${HELM:-$HOME/.cache/jammy-tools/bin/helm}
export PROBE_URL=http://127.0.0.1:18080/healthz PROBE_SSH='' PROBE_COUNT=60 EXPECTED_PODS=2
h=("$HELM" --kubeconfig "$KUBECONFIG_A" -n "$NAMESPACE")
"${h[@]}" install "$RELEASE" "$here/dummy-chart" --create-namespace --wait=watcher --timeout 5m >/dev/null
"${h[@]}" upgrade "$RELEASE" "$here/dummy-chart" --set revisionMark=2 --wait=watcher --timeout 5m >/dev/null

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

RELEASE=missing expect 2 'missing release exits 2 without change' 'not found' "$script"
EXPECTED_PODS=3 expect 2 'wrong Pod count exits 2 without change' 'precondition' "$script"
[[ $("${h[@]}" status "$RELEASE" -o json | jq -r .version) == 2 ]] || { echo 'FAIL preconditions changed the release' >&2; exit 1; }
echo 'PASS failed preconditions left revision 2'
kubectl --kubeconfig "$KUBECONFIG_A" -n "$NAMESPACE" wait --for=condition=Ready pod -l app.kubernetes.io/instance="$RELEASE" --timeout=120s >/dev/null
out=$("$script" 2>&1) || { printf 'FAIL rollback rehearsal\n%s\n' "$out" >&2; exit 1; }
for must in 'REVISION_BEFORE=2 PODS_BEFORE=2/2' 'REVISION_AFTER=3 STATUS_AFTER=deployed PODS_READY=2/2 MANIFEST_SAME=yes' \
    'PROBE_ERRORS=0 PROBE_COVERED_READY=yes' 'site-a-app.sh: PASS'; do
    [[ $out == *"$must"* ]] || { printf 'FAIL output lacks %s\n%s\n' "$must" "$out" >&2; exit 1; }
    printf 'PASS output has %s\n' "$must"
done
out=$("${h[@]}" history "$RELEASE" -o json | jq -r 'map("\(.revision):\(.status)") | join(" ")')
[[ $out == '1:superseded 2:superseded 3:deployed' ]] || { echo "FAIL history: $out" >&2; exit 1; }
echo 'PASS history is 1:superseded 2:superseded 3:deployed'
mark=$(kubectl --kubeconfig "$KUBECONFIG_A" -n "$NAMESPACE" get deploy "$RELEASE" -o jsonpath='{.spec.template.metadata.annotations.ha-dr/revision-mark}')
[[ $mark == 2 ]] || { echo "FAIL revision mark $mark" >&2; exit 1; }
echo 'PASS rolled-back release keeps revision 2 content'

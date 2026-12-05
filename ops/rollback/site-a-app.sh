#!/usr/bin/env bash
# Usage: ops/rollback/site-a-app.sh
# Rehearses `helm rollback` of the site A app release to its current
# revision while probing the control API, then checks every release Pod is
# Ready, the new revision is deployed with the same manifest, and the probe
# saw no error. Environment overrides exist only for the k3d rehearsal.
# Exit: 0 PASS, 1 a check failed, 2 precondition failed (nothing changed).
set -euo pipefail

KUBECONFIG_A=${KUBECONFIG_A:-$HOME/.kube/site-a/kubeconfig}
RELEASE=${RELEASE:-jammy-platform}
NAMESPACE=${NAMESPACE:-jammy}
PROBE_URL=${PROBE_URL:-http://10.11.10.2:30080/}
PROBE_SSH=${PROBE_SSH-jammy-main}
PROBE_COUNT=${PROBE_COUNT:-360}
EXPECTED_PODS=${EXPECTED_PODS:-15}
HELM=${HELM:-$HOME/.cache/jammy-tools/bin/helm}

helm_a=("$HELM" --kubeconfig "$KUBECONFIG_A" -n "$NAMESPACE")
kube_a=(kubectl --kubeconfig "$KUBECONFIG_A" -n "$NAMESPACE")
selector=app.kubernetes.io/instance=$RELEASE
work=$(mktemp -d)
probe_pid=''
# Invoked by the EXIT trap below.
# shellcheck disable=SC2329
cleanup() {
    if [[ -n $probe_pid ]]; then
        kill "$probe_pid" 2>/dev/null || true
        wait "$probe_pid" 2>/dev/null || true
    fi
    rm -rf "$work"
}
trap cleanup EXIT

# Prints "<ready> <total>" for the release Pods that are not terminating.
pod_counts() {
    "${kube_a[@]}" get pods -l "$selector" -o json | jq -r '
        [.items[] | select(.metadata.deletionTimestamp == null)] as $p
        | "\([$p[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length) \($p | length)"'
}

manifest_sha() {
    "${helm_a[@]}" get manifest "$RELEASE" --revision "$1" | shasum -a 256 | cut -d' ' -f1
}

status_json=$("${helm_a[@]}" status "$RELEASE" -o json) || {
    echo "site-a-app.sh: release $RELEASE not found in $NAMESPACE" >&2
    exit 2
}
rev=$(jq -r .version <<< "$status_json")
state=$(jq -r .info.status <<< "$status_json")
if [[ $state != deployed ]]; then
    echo "site-a-app.sh: release status is $state, expected deployed" >&2
    exit 2
fi
read -r ready total < <(pod_counts)
if ((ready != EXPECTED_PODS || total != EXPECTED_PODS)); then
    echo "site-a-app.sh: precondition: $ready/$total Pods Ready, expected $EXPECTED_PODS/$EXPECTED_PODS" >&2
    exit 2
fi
sha_before=$(manifest_sha "$rev")
echo "REVISION_BEFORE=$rev PODS_BEFORE=$ready/$total"

# Control API probe: one GET every 0.5 s, PROBE_COUNT times; "<epoch> <code>".
# Single quotes on purpose: the script expands on the probe host.
# shellcheck disable=SC2016
probe_script='u=$1; n=$2; for ((i = 0; i < n; i++)); do printf "%s %s\n" "$(date +%s)" "$(curl -s -o /dev/null -w "%{http_code}" --max-time 2 "$u")"; sleep 0.5; done'
if [[ -n $PROBE_SSH ]]; then
    ssh -o BatchMode=yes -o ConnectTimeout=8 "$PROBE_SSH" "bash -c $(printf '%q' "$probe_script") _ $PROBE_URL $PROBE_COUNT" > "$work/probe.log" &
else
    bash -c "$probe_script" _ "$PROBE_URL" "$PROBE_COUNT" > "$work/probe.log" &
fi
probe_pid=$!
sleep 5

rc=0
"${helm_a[@]}" rollback "$RELEASE" "$rev" --wait=watcher --timeout 10m --history-max 0 || rc=$?
if ((rc != 0)); then
    echo "site-a-app.sh: helm rollback failed (exit $rc)" >&2
    echo "REVERT: $HELM --kubeconfig $KUBECONFIG_A -n $NAMESPACE rollback $RELEASE $rev --wait=watcher --timeout 10m --history-max 0"
    exit 1
fi
while IFS= read -r deploy; do
    "${kube_a[@]}" rollout status "$deploy" --timeout=300s
done < <("${kube_a[@]}" get deploy -l "$selector" -o name)
for ((i = 0; i < 60; i++)); do
    read -r ready total < <(pod_counts)
    ((ready == EXPECTED_PODS && total == EXPECTED_PODS)) && break
    sleep 5
done
ready_at=$(date +%s)

wait "$probe_pid" || true
probe_pid=''
probe_total=$(wc -l < "$work/probe.log" | tr -d ' ')
probe_errors=$(awk '$2 != "200"' "$work/probe.log" | wc -l | tr -d ' ')
probe_last=$(tail -n 1 "$work/probe.log" | cut -d' ' -f1)
probe_codes=$(cut -d' ' -f2 "$work/probe.log" | LC_ALL=C sort | uniq -c | awk '{printf "%s%s:%s", sep, $2, $1; sep = ","}')

after_json=$("${helm_a[@]}" status "$RELEASE" -o json)
rev_after=$(jq -r .version <<< "$after_json")
state_after=$(jq -r .info.status <<< "$after_json")
sha_after=$(manifest_sha "$rev_after")
same=no
[[ $sha_after == "$sha_before" ]] && same=yes
covered=no
[[ -n $probe_last ]] && ((probe_last >= ready_at)) && covered=yes

echo "REVISION_AFTER=$rev_after STATUS_AFTER=$state_after PODS_READY=$ready/$total MANIFEST_SAME=$same"
echo "PROBE_TOTAL=$probe_total PROBE_ERRORS=$probe_errors PROBE_COVERED_READY=$covered"
echo "PROBE_CODES=$probe_codes"
if ((rev_after == rev + 1)) && [[ $state_after == deployed && $same == yes && $covered == yes ]] \
    && ((ready == EXPECTED_PODS && total == EXPECTED_PODS && probe_errors == 0 && probe_total > 0)); then
    echo 'site-a-app.sh: PASS'
    exit 0
fi
echo 'site-a-app.sh: FAIL' >&2
exit 1

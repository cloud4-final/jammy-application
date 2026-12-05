#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
# Usage: ops/baseline/collect.sh <out-dir>
# Read-only collection of site A/B state. <out-dir> must not exist or be empty.
# Exit: 0 ok, 2 usage, 3 secret pattern found (nothing written), 4 site A API unreachable.
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
source "$here/lib.sh"

out=${1:-}
if [[ -z $out ]]; then
    echo 'usage: collect.sh <out-dir>' >&2
    exit 2
fi
if [[ -e $out && -n $(ls -A "$out") ]]; then
    echo "collect.sh: $out exists and is not empty" >&2
    exit 2
fi

KUBECONFIG_A=${KUBECONFIG_A:-$HOME/.kube/site-a/kubeconfig}
HELM=${HELM:-$HOME/.cache/jammy-tools/bin/helm}
SSH_OPTS=(-o BatchMode=yes -o ConnectTimeout=8)
HOSTS=(jammy-main jammy-a1 jammy-a2 jammy-b1 jammy-b2
    cp-main app-main js-main db-main s3-main
    cp-a1 app-a1 js-a1 db-a1
    cp-a2 app-a2 js-a2 db-a2
    app-b1 js-b1 db-b1 cp-b2 app-b2 db-b2)

tmp=$(mktemp -d)
tunnel_pid=''
# Invoked by the EXIT trap below.
# shellcheck disable=SC2329
cleanup() {
    if [[ -n $tunnel_pid ]]; then
        kill "$tunnel_pid" 2>/dev/null || true
        wait "$tunnel_pid" 2>/dev/null || true
    fi
    rm -rf "$tmp"
}
trap cleanup EXIT

rsh() {
    local host=$1
    shift
    ssh -n "${SSH_OPTS[@]}" "$host" "$@"
}

kube_ok() {
    kubectl --kubeconfig "$KUBECONFIG_A" get --raw /readyz >/dev/null 2>&1
}

ensure_tunnel() {
    kube_ok && return 0
    ssh -N "${SSH_OPTS[@]}" -o ExitOnForwardFailure=yes -L 16443:10.11.10.1:6443 yang@jammy-main &
    tunnel_pid=$!
    local i
    for ((i = 0; i < 20; i++)); do
        kube_ok && return 0
        sleep 0.5
    done
    echo 'collect.sh: site A API unreachable through 127.0.0.1:16443' >&2
    exit 4
}

psql_at() {
    # psql_at HOST SEPARATOR SQL
    rsh "$1" "cd /tmp && sudo -n -u postgres psql -XAt -F '$2' -c \"$3\""
}

collect_helm() {
    "$HELM" --kubeconfig "$KUBECONFIG_A" get values jammy-platform -n jammy -o yaml \
        | redact_text > "$tmp/helm-values-site-a.yaml"
}

collect_pg() {
    local db
    {
        for db in db-main db-a1 db-a2; do
            echo "## $db pg_hba.conf"
            rsh "$db" 'sudo -n cat /etc/postgresql/17/main/pg_hba.conf' | strip_conf
            echo "## $db postgresql.auto.conf"
            rsh "$db" 'sudo -n cat /var/lib/postgresql/17/main/postgresql.auto.conf' | strip_conf
            echo "## $db pg_settings source=configuration file"
            psql_at "$db" '=' "select name, setting from pg_settings where source = 'configuration file' order by name"
        done
        echo '## db-main pg_stat_replication'
        psql_at db-main '|' 'select application_name, client_addr, state, sync_state, sync_priority from pg_stat_replication order by application_name'
    } | redact_text > "$tmp/pg-settings.txt"
}

collect_pgbackrest() {
    rsh db-main 'cd /tmp && sudo -n -u postgres pgbackrest --stanza=jammy info --output=json' \
        | norm_pgbackrest | redact_json > "$tmp/pgbackrest-info.json"
}

collect_nats() {
    ssh "${SSH_OPTS[@]}" js-main 'sudo -n bash -s' <<'REMOTE' | norm_nats_streams | redact_json > "$tmp/nats-streams.json"
set -euo pipefail
export NATS_URL=nats://127.0.0.1:4222 NATS_USER=admin
NATS_PASSWORD=$(cat /etc/nats/secret/admin)
export NATS_PASSWORD
for s in $(nats stream ls -n | LC_ALL=C sort); do
    nats stream info "$s" --json
done
REMOTE
}

collect_k3s() {
    local dir=$tmp/k3s-config cp
    local cols='NAME:.metadata.name,VERSION:.status.nodeInfo.kubeletVersion,READY:.status.conditions[?(@.type=="Ready")].status,UNSCHEDULABLE:.spec.unschedulable,TAINTS:.spec.taints[*].key'
    mkdir "$dir"
    for cp in cp-main cp-a1 cp-a2 cp-b2; do
        rsh "$cp" 'sudo -n cat /etc/rancher/k3s/config.yaml' | redact_text > "$dir/$cp.yaml"
        rsh "$cp" 'sudo -n ls -1 /etc/rancher/k3s' > "$dir/$cp.files"
        rsh "$cp" 'k3s --version | head -1' > "$dir/$cp.version"
    done
    rsh cp-main 'sudo -n k3s kubectl get --raw /db/info' | norm_etcd_members | redact_json > "$dir/etcd-members-site-a.json"
    rsh cp-b2 "sudo -n test -f /var/lib/rancher/k3s/server/db/state.db && echo 'datastore: sqlite (etcd disabled)'" > "$dir/etcd-members-site-b.txt"
    rsh cp-main "sudo -n k3s kubectl get nodes --no-headers -o custom-columns='$cols'" | awk '{$1 = $1; print}' | LC_ALL=C sort > "$dir/nodes-site-a.txt"
    rsh cp-b2 "sudo -n k3s kubectl get nodes --no-headers -o custom-columns='$cols'" | awk '{$1 = $1; print}' | LC_ALL=C sort > "$dir/nodes-site-b.txt"
}

collect_site_b() {
    {
        echo '## releases (helm release records on cp-b2): namespace name revision status'
        rsh cp-b2 'sudo -n k3s kubectl get secret -A -l owner=helm --no-headers -o custom-columns=NS:.metadata.namespace,NAME:.metadata.labels.name,VERSION:.metadata.labels.version,STATUS:.metadata.labels.status' \
            | awk '{$1 = $1; print}' | LC_ALL=C sort
        echo '## db_b2 replication (db-main pg_stat_replication)'
        psql_at db-main '|' "select application_name, client_addr, state, sync_state from pg_stat_replication where application_name = 'db_b2'"
        echo '## db-b2 recovery and wal receiver: in_recovery|status|sender_host|slot_name'
        psql_at db-b2 '|' 'select pg_is_in_recovery(), (select status from pg_stat_wal_receiver), (select sender_host from pg_stat_wal_receiver), (select slot_name from pg_stat_wal_receiver)'
        echo '## js-b1 leafnode (leafz)'
        rsh js-b1 'curl -s --max-time 5 http://127.0.0.1:8222/leafz' \
            | jq -c '[.leafs[]? | {name, account, ip, port, is_spoke}] | sort_by(.name)'
        echo '## pods (airflow-test, jammy): namespace name-prefix priority priorityClassName'
        rsh cp-b2 'sudo -n k3s kubectl get pods -A -o json' \
            | jq -r '.items[] | select(.metadata.namespace == "airflow-test" or .metadata.namespace == "jammy")
                | [.metadata.namespace, (.metadata.generateName // .metadata.name), (.spec.priority // 0 | tostring), (.spec.priorityClassName // "-")] | @tsv' \
            | LC_ALL=C sort
        echo '## priorityclasses: name value globalDefault preemptionPolicy'
        rsh cp-b2 'sudo -n k3s kubectl get priorityclass --no-headers -o custom-columns=NAME:.metadata.name,VALUE:.value,DEFAULT:.globalDefault,PREEMPT:.preemptionPolicy' \
            | awk '{$1 = $1; print}' | LC_ALL=C sort
    } | redact_text > "$tmp/site-b.txt"
}

host_state() {
    local host=$1 raw
    if raw=$(ssh "${SSH_OPTS[@]}" "$host" bash -s < "$here/hosts-state-remote.sh" 2>/dev/null) \
        || { sleep 2; raw=$(ssh "${SSH_OPTS[@]}" "$host" bash -s < "$here/hosts-state-remote.sh" 2>/dev/null); }; then
        printf '%s\n' "$raw" | hosts_state_entry "$host"
    else
        jq -n --arg host "$host" '{($host): {reachable: false}}'
    fi
}

collect_hosts() {
    local host
    for host in "${HOSTS[@]}"; do
        host_state "$host"
    done | jq -s 'add' | redact_json > "$tmp/hosts-state.json"
}

ensure_tunnel
collect_helm
collect_pg
collect_pgbackrest
collect_nats
collect_k3s
collect_site_b
collect_hosts

if grep -rqiE 'password|secret|key=' "$tmp"; then
    echo 'collect.sh: secret pattern found after redaction; nothing written. Files:' >&2
    grep -rliE 'password|secret|key=' "$tmp" | sed "s#^$tmp/##" >&2
    exit 3
fi
mkdir -p "$out"
cp -R "$tmp/." "$out/"
echo "collect.sh: wrote $(find "$out" -type f | wc -l | tr -d ' ') files to $out"

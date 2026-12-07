#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: k3d-smoke.sh [--dry-run | --run] [--scratch-dir PATH]

The default is a dry run. --run creates and deletes one uniquely named task15-* k3d
cluster, installs the monitoring chart, and checks one local scrape. It never updates
the default kubeconfig context.
USAGE
}

mode=dry-run
scratch_root=${TASK15_SCRATCH_ROOT:-/private/tmp/claude-501/s/656326172538/scratchpad}
while (($#)); do
  case "$1" in
    --dry-run) mode=dry-run ;;
    --run) mode=run ;;
    --scratch-dir)
      (($# >= 2)) || { usage >&2; exit 2; }
      scratch_root=$2
      shift
      ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
  shift
done

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
chart="$repo_root/deploy/monitoring"
if [[ "$mode" == dry-run ]]; then
  printf 'DRY RUN: create one task15-* k3d cluster with app-main/app-a1/app-a2 node names.\n'
  printf 'Would install %s with values-site-a.yaml, wait for workloads, query the KSM scrape, then delete only that cluster.\n' "$chart"
  printf 'Scratch evidence root: %s\n' "$scratch_root"
  exit 0
fi

for tool in k3d kubectl helm curl; do
  command -v "$tool" >/dev/null 2>&1 || { printf 'missing required command: %s\n' "$tool" >&2; exit 1; }
done
mkdir -p "$scratch_root"
run_dir=$(mktemp -d "$scratch_root/task15-k3d-smoke.XXXXXX")
cluster_name="task15-mon-$(date +%s)-$$"
kubeconfig="$run_dir/kubeconfig"
secret_file="$run_dir/pg-mon.env"
cluster_owned=0
port_forward_pid=
exec > >(tee -a "$run_dir/k3d-smoke.log") 2>&1

# shellcheck disable=SC2329 # Invoked by the EXIT trap below.
cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [[ -n "$port_forward_pid" ]] && kill -0 "$port_forward_pid" 2>/dev/null; then
    kill "$port_forward_pid" 2>/dev/null || true
    wait "$port_forward_pid" 2>/dev/null || true
  fi
  if ((cluster_owned)); then
    k3d cluster delete "$cluster_name" || true
  fi
  rm -f "$kubeconfig" "$secret_file"
  printf 'k3d smoke evidence: %s\n' "$run_dir"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if k3d cluster list | awk 'NR > 1 { print $1 }' | grep -Fxq "$cluster_name"; then
  printf 'refusing to use existing cluster name %s\n' "$cluster_name" >&2
  exit 1
fi

printf 'Creating isolated cluster %s\n' "$cluster_name"
cluster_owned=1
k3d cluster create "$cluster_name" \
  --agents 2 \
  --k3s-arg '--node-name=app-main@server:0' \
  --k3s-arg '--node-name=app-a1@agent:0' \
  --k3s-arg '--node-name=app-a2@agent:1' \
  --kubeconfig-update-default=false \
  --kubeconfig-switch-context=false \
  --wait --timeout 240s
k3d kubeconfig get "$cluster_name" > "$kubeconfig"
chmod 600 "$kubeconfig"
export KUBECONFIG="$kubeconfig"
kubectl wait --for=condition=Ready nodes --all --timeout=240s
kubectl get nodes -o wide
for node in app-main app-a1 app-a2; do
  kubectl get node "$node" >/dev/null
done

kubectl create namespace monitoring
kubectl create namespace jammy
printf 'DATA_SOURCE_NAME=postgresql://monitoring@localhost:5432/monitoring?sslmode=disable\n' > "$secret_file"
kubectl -n monitoring create secret generic pg-mon --from-env-file="$secret_file"
helm upgrade --install monitoring "$chart" \
  --namespace monitoring \
  --values "$chart/values-site-a.yaml" \
  --kubeconfig "$kubeconfig" \
  --wait --timeout 10m
while IFS= read -r deployment; do
  kubectl -n monitoring rollout status "$deployment" --timeout=10m
done < <(kubectl -n monitoring get deployments -o name)
kubectl -n monitoring get pods -o wide

python3 -c 'import socket; s=socket.socket(); s.bind(("localhost", 18429)); s.close()' || {
  printf 'localhost port 18429 is already in use; refusing to query a different service.\n' >&2
  exit 1
}
kubectl --kubeconfig "$kubeconfig" -n monitoring port-forward svc/vm 18429:8428 > "$run_dir/port-forward.log" 2>&1 &
port_forward_pid=$!
query='count(up{job="kube-state-metrics"})'
deadline=$((SECONDS + 240))
while ((SECONDS < deadline)); do
  if curl --silent --fail --get http://localhost:18429/api/v1/query --data-urlencode "query=$query" \
    | python3 -c 'import json,sys; data=json.load(sys.stdin); rows=data.get("data",{}).get("result",[]); sys.exit(0 if rows and float(rows[0]["value"][1]) == 1 else 1)' 2>/dev/null; then
    printf 'PASS: %s returned 1 in the throwaway cluster.\n' "$query"
    exit 0
  fi
  sleep 5
done
printf 'FAIL: %s did not return 1 before timeout.\n' "$query" >&2
cat "$run_dir/port-forward.log" >&2 2>/dev/null || true
exit 1

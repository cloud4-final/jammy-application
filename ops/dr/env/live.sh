#!/usr/bin/env bash

export PATH="$HOME/.cache/jammy-tools/t07bin:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH"
HELM=${HELM:-$HOME/.cache/jammy-tools/bin/helm}

DR_SITE_A=${DR_SITE_A:-jammy-a}
DR_SITE_B=${DR_SITE_B:-jammy-b}
DR_HOLDER_A=${DR_HOLDER_A:-A}
DR_HOLDER_B=${DR_HOLDER_B:-B}
export DR_A_LEASE_MODE=disabled
DR_LEASE_TABLE=${DR_LEASE_TABLE:-jammy-lease}
DR_EVIDENCE_DIR=${DR_EVIDENCE_DIR:-ops/evidence/2026-12-05/task-11/live}
DR_A_REPLICAS_FILE=${DR_A_REPLICAS_FILE:-$DR_EVIDENCE_DIR/a-replicas.tsv}

dr_lease() {
  local root
  root=$(git rev-parse --show-toplevel)
  uv run --no-project --python 3.14.10 --with boto3==1.43.127 \
    "$root/ops/dr/lease.py" --endpoint "${DR_DDB_ENDPOINT:-}" \
    --table "$DR_LEASE_TABLE" "$@"
}

dr_psql_a() {
  ssh -n db-main "cd /tmp && sudo -n -u postgres psql -d jammy -XAt -F'|' -v ON_ERROR_STOP=1 -c $(printf %q "$1")"
}

dr_psql_b() {
  ssh -n db-b2 "cd /tmp && sudo -n -u postgres psql -d jammy -XAt -F'|' -v ON_ERROR_STOP=1 -c $(printf %q "$1")"
}

dr_preflight_b() {
  [[ -n ${KUBECONFIG_B:-} ]] || return 1
  kubectl --kubeconfig "$KUBECONFIG_B" -n jammy get deploy jammy-platform-dispatcher >/dev/null &&
    "$HELM" --kubeconfig "$KUBECONFIG_B" -n jammy status jammy-platform >/dev/null
}

dr_dispatcher_b() {
  kubectl --kubeconfig "${KUBECONFIG_B:?KUBECONFIG_B must be set}" -n jammy \
    scale deploy/jammy-platform-dispatcher --replicas="$1"
}

dr_dispatcher_a() {
  kubectl --kubeconfig "${KUBECONFIG_A:?KUBECONFIG_A must be set}" -n jammy \
    scale deploy/jammy-platform-dispatcher --replicas="$1"
}

dr_has_s3_secret() {
  kubectl --kubeconfig "${KUBECONFIG_B:?KUBECONFIG_B must be set}" -n jammy \
    get secret jammy-meter-s3 -o name >/dev/null
}

dr_activate_b() {
  local mode=${1:-} root
  local -a args
  root=$(git rev-parse --show-toplevel)
  : "${DR_IMAGE_TAG:?DR_IMAGE_TAG must be set}"
  args=(upgrade jammy-platform "$root/deploy/helm/jammy-platform" -n jammy
    -f "$root/deploy/helm/site-values/site-b.yaml"
    -f "$root/deploy/helm/site-values/site-b-active.yaml")
  if [[ -n ${DR_EXTRA_VALUES:-} ]]; then
    args+=(-f "$DR_EXTRA_VALUES")
  fi
  args+=(--set-string "global.image.tag=$DR_IMAGE_TAG")
  if [[ $mode == no-s3 ]]; then
    args+=(--set archiver.replicas=0 --set portal-publisher.replicas=0)
  elif [[ -n $mode ]]; then
    return 2
  fi
  args+=(--wait=watcher --timeout 5m)
  "$HELM" "${args[@]}"
}

dr_standby_b() {
  local root
  root=$(git rev-parse --show-toplevel)
  : "${DR_IMAGE_TAG:?DR_IMAGE_TAG must be set}"
  local -a args
  args=(upgrade jammy-platform "$root/deploy/helm/jammy-platform" -n jammy
    -f "$root/deploy/helm/site-values/site-b.yaml")
  if [[ -n ${DR_EXTRA_VALUES:-} ]]; then
    args+=(-f "$DR_EXTRA_VALUES")
  fi
  args+=(--set-string "global.image.tag=$DR_IMAGE_TAG" --wait=watcher --timeout 5m)
  "$HELM" "${args[@]}"
}

dr_stop_a_apps() {
  local kubeconfig=${KUBECONFIG_A:?KUBECONFIG_A must be set} temp name replicas
  mkdir -p "$(dirname "$DR_A_REPLICAS_FILE")"
  if [[ ! -e $DR_A_REPLICAS_FILE ]]; then
    temp="$DR_A_REPLICAS_FILE.tmp.$$"
    if ! kubectl --kubeconfig "$kubeconfig" -n jammy get deploy \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.replicas}{"\n"}{end}' >"$temp"; then
      rm -f "$temp"
      return 1
    fi
    if [[ -e $DR_A_REPLICAS_FILE ]]; then
      rm -f "$temp"
    else
      mv "$temp" "$DR_A_REPLICAS_FILE"
    fi
  fi
  [[ -s $DR_A_REPLICAS_FILE ]] || return 1
  while IFS=$'\t' read -r name replicas; do
    [[ -n $name ]] || continue
    kubectl --kubeconfig "$kubeconfig" -n jammy scale "$name" --replicas=0 || return 1
  done <"$DR_A_REPLICAS_FILE"
}

dr_start_a_apps() {
  local name replicas
  [[ -s $DR_A_REPLICAS_FILE ]] || return 1
  while IFS=$'\t' read -r name replicas; do
    [[ -n $name && $replicas =~ ^[0-9]+$ ]] || return 1
    kubectl --kubeconfig "${KUBECONFIG_A:?KUBECONFIG_A must be set}" -n jammy \
      scale "$name" --replicas="$replicas" || return 1
  done <"$DR_A_REPLICAS_FILE"
}

dr_a_apps_stopped() {
  local replicas
  local -a values
  replicas=$(kubectl --kubeconfig "${KUBECONFIG_A:?KUBECONFIG_A must be set}" -n jammy \
    get deploy -o jsonpath='{.items[*].spec.replicas}') || return 1
  read -r -a values <<<"$replicas"
  for replicas in "${values[@]}"; do
    [[ $replicas == 0 ]] || return 1
  done
}

dr_a_replicas_known() {
  [[ -s $DR_A_REPLICAS_FILE ]]
}

dr_a_replicas_ready() {
  local result
  result=$(dr_psql_a "/* dr:a_replicas_ready */ SELECT count(*) >= 1 FROM pg_stat_replication WHERE state='streaming' AND application_name IN ('db_a1','db_a2')") || return 1
  [[ $result == t ]]
}

dr_stop_pg_a() {
  ssh -n db-main 'sudo -n systemctl stop postgresql@17-main'
}

dr_start_pg_a() {
  ssh -n db-main 'sudo -n systemctl start postgresql@17-main'
}

dr_stop_pg_b() {
  ssh -n db-b2 'sudo -n systemctl stop postgresql@17-main'
}

dr_start_pg_b() {
  ssh -n db-b2 'sudo -n systemctl start postgresql@17-main'
}

dr_pg_b_stopped() {
  local state
  state=$(ssh -n db-b2 'sudo -n systemctl is-active postgresql@17-main || true') || return 1
  [[ $state != active ]] || return 1
  ! ssh -n db-b2 'pg_isready -h db-b2' >/dev/null 2>&1
}

dr_rewind_a() {
  printf '%s\n' 'MANUAL RECLONE required: see ops/dr/RUNBOOK.md re-clone'
  return 3
}

dr_rewind_b() {
  printf '%s\n' 'MANUAL RECLONE required: see ops/dr/RUNBOOK.md re-clone'
  return 3
}

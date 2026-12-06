#!/usr/bin/env bash

DR_K3D_ENV_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=ops/dr/env/compose.sh
source "$DR_K3D_ENV_DIR/compose.sh"

KUBECONFIG_B=${KUBECONFIG_B:-${RUN:?RUN must name the drill directory}/kubeconfig}
export KUBECONFIG_B

dr_preflight_b() {
  kubectl --kubeconfig "$KUBECONFIG_B" -n jammy get deploy jammy-platform-dispatcher >/dev/null \
    && "$HELM" --kubeconfig "$KUBECONFIG_B" -n jammy status jammy-platform >/dev/null
}

dr_has_s3_secret() {
  kubectl --kubeconfig "$KUBECONFIG_B" -n jammy get secret jammy-meter-s3 -o name >/dev/null 2>&1
}

dr_dispatcher_b() {
  case "${1:-}" in
    0|1) kubectl --kubeconfig "$KUBECONFIG_B" -n jammy scale deploy/jammy-platform-dispatcher --replicas="$1" ;;
    *) return 2 ;;
  esac
}

dr_activate_b() {
  local -a helm_args
  helm_args=(
    upgrade jammy-platform deploy/helm/jammy-platform -n jammy
    -f deploy/helm/site-values/site-b.yaml
    -f deploy/helm/site-values/site-b-active.yaml
  )
  if [[ -n "${DR_EXTRA_VALUES:-}" ]]; then
    helm_args+=(-f "$DR_EXTRA_VALUES")
  fi
  helm_args+=(--set-string "global.image.tag=$DR_IMAGE_TAG" --wait=watcher --timeout 5m)
  if [[ "${1:-}" == no-s3 ]]; then
    helm_args+=(--set archiver.replicas=0 --set portal-publisher.replicas=0)
  elif [[ -n "${1:-}" ]]; then
    return 2
  fi
  "$HELM" --kubeconfig "$KUBECONFIG_B" "${helm_args[@]}"
}

dr_standby_b() {
  local -a helm_args
  helm_args=(upgrade jammy-platform deploy/helm/jammy-platform -n jammy -f deploy/helm/site-values/site-b.yaml)
  if [[ -n "${DR_EXTRA_VALUES:-}" ]]; then
    helm_args+=(-f "$DR_EXTRA_VALUES")
  fi
  helm_args+=(--set-string "global.image.tag=$DR_IMAGE_TAG" --wait=watcher --timeout 5m)
  "$HELM" --kubeconfig "$KUBECONFIG_B" "${helm_args[@]}"
}

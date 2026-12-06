#!/usr/bin/env bash
set -euo pipefail

usage() {
  printf 'usage: %s --env FILE [--a-confirmed-down] [--realign] [--allow-no-s3]\n' "$0" >&2
  exit 2
}

env_file=
a_confirmed_down=0
allow_realign=0
allow_no_s3=0
while (($#)); do
  case "$1" in
    --env)
      (($# >= 2)) || usage
      env_file=$2
      shift 2
      ;;
    --a-confirmed-down)
      a_confirmed_down=1
      shift
      ;;
    --realign)
      allow_realign=1
      shift
      ;;
    --allow-no-s3)
      allow_no_s3=1
      shift
      ;;
    *) usage ;;
  esac
done
[[ -n $env_file && -f $env_file ]] || usage
if [[ $env_file != /* ]]; then
  env_file="$PWD/$env_file"
fi

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo_root=$(cd "$script_dir/../.." && pwd)
cd "$repo_root"
# shellcheck disable=SC1090
source "$env_file"
# shellcheck source=ops/dr/lib.sh
source "$script_dir/lib.sh"
mkdir -p "$DR_EVIDENCE_DIR"

[[ $DR_A_LEASE_MODE == disabled || $DR_A_LEASE_MODE == dynamodb ]] || usage

if ! dr_preflight_b || [[ $(dr_psql_b '/* dr:ping */ SELECT 1') != 1 ]]; then
  dr_die 10 'ERROR b-preflight-failed'
fi
if [[ $DR_A_LEASE_MODE == disabled && $a_confirmed_down != 1 ]]; then
  dr_die 10 'ERROR a-not-confirmed-down'
fi

no_s3=0
if ! dr_has_s3_secret; then
  if [[ $allow_no_s3 != 1 ]]; then
    dr_die 12 'ERROR s3-secret-missing: create Secret jammy-meter-s3 in namespace jammy on site B, or pass --allow-no-s3 to switch without archiver and portal-publisher'
  fi
  no_s3=1
  dr_log 'WARN s3-secret-missing: archiver and portal-publisher scaled to 0; archiving is delayed while JetStream buffers (raw maxAge 6h) and portal publish is paused'
fi

takeover_json=$(dr_lease takeover --holder "$DR_HOLDER_B" --wait 30) || dr_die 11 'ERROR lease-not-acquired'
takeover_holder=$(dr_json_field holder "$takeover_json") || dr_die 11 'ERROR lease-not-acquired'
takeover_epoch=$(dr_json_field epoch "$takeover_json") || dr_die 11 'ERROR lease-not-acquired'
takeover_previous=$(dr_json_field previous_holder "$takeover_json") || dr_die 11 'ERROR lease-not-acquired'
takeover_at=$(dr_json_field at "$takeover_json") || dr_die 11 'ERROR lease-not-acquired'
[[ $takeover_holder == "$DR_HOLDER_B" ]] || dr_die 11 'ERROR lease-not-acquired'
takeover_db=$(dr_psql_b '/* dr:clock */ SELECT extract(epoch from clock_timestamp())') || dr_die 11 'ERROR lease-not-acquired'
dr_log "TAKEOVER previous_holder=$takeover_previous epoch=$takeover_epoch"
printf 'TAKEOVER at=%s db=%s epoch=%s\n' "$takeover_at" "$takeover_db" "$takeover_epoch"

if dr_check_epoch dr_psql_b "$DR_SITE_B" "$DR_HOLDER_B" "$allow_realign"; then
  :
else
  exit $?
fi

recovery=$(dr_psql_b '/* dr:in_recovery */ SELECT pg_is_in_recovery()') || dr_die 30 'ERROR promote-failed'
if [[ $recovery == t ]]; then
  promoted=$(dr_psql_b '/* dr:promote */ SELECT pg_promote(true, 30)') || dr_die 30 'ERROR promote-failed'
  [[ $promoted == t ]] || dr_die 30 'ERROR promote-failed'
  deadline=$((SECONDS + 30))
  while :; do
    recovery=$(dr_psql_b '/* dr:in_recovery */ SELECT pg_is_in_recovery()') || dr_die 30 'ERROR promote-failed'
    [[ $recovery == f ]] && break
    ((SECONDS < deadline)) || dr_die 30 'ERROR promote-failed'
    sleep 0.5
  done
elif [[ $recovery != f ]]; then
  dr_die 30 'ERROR promote-failed'
fi

if dr_check_epoch dr_psql_b "$DR_SITE_B" "$DR_HOLDER_B" "$allow_realign"; then
  :
else
  exit $?
fi

lease_json=$(dr_lease get) || dr_die 11 'ERROR lease-not-acquired'
current_epoch=$(dr_json_field epoch "$lease_json") || dr_die 11 'ERROR lease-not-acquired'
dr_dispatcher_b 1 || dr_die 40 'ERROR dispatcher-b-scale-failed'
fence_sql="/* dr:fence_released */ SELECT count(*)=1 FROM jammy.site_lease_state WHERE site_id='$DR_SITE_B' AND epoch=$current_epoch AND holder AND NOT fenced AND renewed_at > clock_timestamp() - interval '10 seconds'"
dr_wait_true "$DR_FENCE_TIMEOUT" dr_psql_b "$fence_sql" || dr_die 40 'ERROR fence-not-released'

if [[ $no_s3 == 1 ]]; then
  dr_activate_b no-s3 || dr_die 50 'ERROR helm-activation-failed'
else
  dr_activate_b || dr_die 50 'ERROR helm-activation-failed'
fi
printf 'PROMOTED epoch=%s\n' "$current_epoch"

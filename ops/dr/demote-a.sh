#!/usr/bin/env bash
set -euo pipefail

usage() {
  printf 'usage: %s --env FILE <rejoin|failback> [--recloned] [--b-confirmed-down] [--realign]\n' "$0" >&2
  exit 2
}

env_file=
mode=
recloned=0
b_confirmed_down=0
allow_realign=0
while (($#)); do
  case "$1" in
    --env)
      (($# >= 2)) || usage
      env_file=$2
      shift 2
      ;;
    rejoin|failback)
      [[ -z $mode ]] || usage
      mode=$1
      shift
      ;;
    --recloned)
      recloned=1
      shift
      ;;
    --b-confirmed-down)
      b_confirmed_down=1
      shift
      ;;
    --realign)
      allow_realign=1
      shift
      ;;
    *) usage ;;
  esac
done
[[ -n $env_file && -f $env_file && -n $mode ]] || usage
[[ $mode != failback || $recloned == 0 ]] || usage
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

lease_holder() {
  local json
  json=$(dr_lease get) || return 1
  dr_json_field holder "$json"
}

takeover_report() {
  local json holder epoch previous at
  json=$1
  holder=$(dr_json_field holder "$json") || return 1
  epoch=$(dr_json_field epoch "$json") || return 1
  previous=$(dr_json_field previous_holder "$json") || return 1
  at=$(dr_json_field at "$json") || return 1
  [[ $holder == "$DR_HOLDER_A" ]] || return 1
  takeover_epoch=$epoch
  takeover_at=$at
  takeover_previous=$previous
}

activate_b_for_revert() {
  if dr_has_s3_secret; then
    dr_activate_b
  else
    dr_activate_b no-s3
  fi
}

revert_dispatcher_only() {
  dr_dispatcher_b 1 || return 1
  if [[ $DR_A_LEASE_MODE == disabled ]]; then
    activate_b_for_revert || return 1
  fi
}

revert_failback() {
  dr_start_pg_b || return 1
  dr_lease takeover --holder "$DR_HOLDER_B" --wait 30 >/dev/null || return 1
  dr_dispatcher_b 1 || return 1
  if [[ $DR_A_LEASE_MODE == disabled ]]; then
    activate_b_for_revert || return 1
  fi
}

failback_error() {
  local code=$1 message=$2
  if ! revert_failback; then
    dr_die 60 'ERROR revert-failed'
  fi
  dr_die "$code" "$message"
}

check_streaming() {
  local psql_fn=$1
  local sql="/* dr:standby_streaming */ SELECT pg_is_in_recovery() AND EXISTS(SELECT 1 FROM pg_stat_wal_receiver WHERE status='streaming')"
  dr_wait_true "$DR_STREAM_TIMEOUT" "$psql_fn" "$sql"
}

if [[ $mode == rejoin ]]; then
  current_holder=$(lease_holder) || dr_die 10 'ERROR lease-holder-unavailable'
  [[ $current_holder == "$DR_HOLDER_B" ]] || dr_die 10 'ERROR lease-holder-not-b'
  recovery=$(dr_psql_b '/* dr:in_recovery */ SELECT pg_is_in_recovery()') || dr_die 10 'ERROR b-not-active'
  [[ $recovery == f ]] || dr_die 10 'ERROR b-not-active'

  dr_stop_a_apps || dr_die 31 'ERROR stop-a-apps-failed'
  if [[ $recloned != 1 ]]; then
    dr_stop_pg_a || dr_die 31 'ERROR stop-pg-a-failed'
    rewind_rc=0
    dr_rewind_a || rewind_rc=$?
    if [[ $rewind_rc == 3 ]]; then
      printf '%s\n' 'RECLONE PENDING: re-clone db-main, then run rejoin --recloned'
      exit 32
    elif [[ $rewind_rc != 0 ]]; then
      dr_die 32 'ERROR rewind-a-failed'
    fi
  fi

  dr_start_pg_a || dr_die 33 'ERROR start-pg-a-failed'
  check_streaming dr_psql_a || dr_die 33 'ERROR standby-a-not-streaming'
  if [[ $DR_A_LEASE_MODE == disabled ]]; then
    printf '%s\n' 'A apps kept at 0: writeFence off'
    exit 0
  fi
  dr_start_a_apps || dr_die 50 'ERROR start-a-apps-failed'
  printf '%s\n' REJOINED
  exit 0
fi

current_holder=$(lease_holder) || dr_die 10 'ERROR lease-holder-unavailable'
[[ $current_holder == "$DR_HOLDER_B" ]] || dr_die 10 'ERROR lease-holder-not-b'
b_recovery=$(dr_psql_b '/* dr:in_recovery */ SELECT pg_is_in_recovery()') || dr_die 10 'ERROR b-not-active'
[[ $b_recovery == f ]] || dr_die 10 'ERROR b-not-active'
a_recovery=$(dr_psql_a '/* dr:in_recovery */ SELECT pg_is_in_recovery()') || dr_die 10 'ERROR a-not-standby'
[[ $a_recovery == t ]] || dr_die 10 'ERROR a-not-standby'
check_streaming dr_psql_a || dr_die 10 'ERROR a-not-streaming'
dr_a_replicas_ready || dr_die 10 'ERROR a-replicas-not-streaming'

if [[ $DR_A_LEASE_MODE == disabled ]]; then
  [[ $b_confirmed_down == 1 ]] || dr_die 10 'ERROR b-not-confirmed-down'
  dr_a_apps_stopped || dr_die 10 'ERROR a-apps-running'
  dr_a_replicas_known || dr_die 10 'ERROR a-replicas-file-missing'
fi

dr_dispatcher_b 0 || dr_die 31 'ERROR dispatcher-b-scale-failed'
if [[ $DR_A_LEASE_MODE == disabled ]]; then
  dr_standby_b || dr_die 31 'ERROR standby-b-failed'
fi

if takeover_json=$(dr_lease takeover --holder "$DR_HOLDER_A" --wait 30); then
  :
else
  if ! revert_dispatcher_only; then
    dr_die 60 'ERROR revert-failed'
  fi
  dr_die 11 'ERROR lease-not-acquired'
fi
takeover_report "$takeover_json" || failback_error 11 'ERROR lease-not-acquired'
takeover_db=$(dr_psql_a '/* dr:clock */ SELECT extract(epoch from clock_timestamp())') || failback_error 11 'ERROR lease-not-acquired'
dr_log "TAKEOVER previous_holder=$takeover_previous epoch=$takeover_epoch"
printf 'TAKEOVER at=%s db=%s epoch=%s\n' "$takeover_at" "$takeover_db" "$takeover_epoch"

if [[ $DR_A_LEASE_MODE == dynamodb ]]; then
  if dr_check_epoch dr_psql_a "$DR_SITE_A" "$DR_HOLDER_A" "$allow_realign"; then
    :
  else
    rc=$?
    failback_error "$rc" 'ERROR epoch-misaligned'
  fi
else
  fence_sql="/* dr:b_fence_stale */ SELECT count(*)=0 FROM jammy.site_lease_state WHERE site_id='$DR_SITE_B' AND holder AND NOT fenced AND renewed_at > clock_timestamp() - interval '10 seconds'"
  dr_wait_true 30 dr_psql_b "$fence_sql" || failback_error 34 'ERROR b-fence-not-stale'
fi

lsn=$(dr_psql_b '/* dr:current_lsn */ SELECT pg_current_wal_lsn()') || failback_error 34 'ERROR current-lsn-unavailable'
lag_sql="/* dr:lsn_replayed */ SELECT pg_wal_lsn_diff(pg_last_wal_replay_lsn(), '$lsn') >= 0"
dr_wait_true "$DR_LAG_TIMEOUT" dr_psql_a "$lag_sql" || failback_error 34 'ERROR a-replica-lagging'

old_writes_sql="/* dr:old_writes */ SELECT (SELECT count(*) FROM jammy.instructions WHERE received_at >= to_timestamp($takeover_db)) + (SELECT count(*) FROM jammy.commands WHERE sent_at >= to_timestamp($takeover_db));"
old_writes=$(dr_psql_b "$old_writes_sql") || failback_error 34 'ERROR old-writes-query-failed'
[[ $old_writes =~ ^[0-9]+$ ]] || failback_error 34 'ERROR old-writes-query-failed'
mkdir -p "$DR_EVIDENCE_DIR"
printf '%s\n' "$old_writes" >"$DR_EVIDENCE_DIR/old-writes-b.txt"

dr_stop_pg_b || failback_error 31 'ERROR stop-pg-b-failed'
dr_pg_b_stopped || failback_error 31 'ERROR pg-b-not-stopped'
dr_wait_true "$DR_LAG_TIMEOUT" dr_psql_a "$lag_sql" || failback_error 34 'ERROR a-replica-lagging'

promoted=$(dr_psql_a '/* dr:promote */ SELECT pg_promote(true, 30)') || dr_die 30 'ERROR promote-a-failed'
[[ $promoted == t ]] || dr_die 30 'ERROR promote-a-failed'
deadline=$((SECONDS + 30))
while :; do
  a_recovery=$(dr_psql_a '/* dr:in_recovery */ SELECT pg_is_in_recovery()') || dr_die 30 'ERROR promote-a-failed'
  [[ $a_recovery == f ]] && break
  ((SECONDS < deadline)) || dr_die 30 'ERROR promote-a-failed'
  sleep 0.5
done

if [[ $DR_A_LEASE_MODE == dynamodb ]]; then
  if dr_check_epoch dr_psql_a "$DR_SITE_A" "$DR_HOLDER_A" "$allow_realign"; then
    :
  else
    exit $?
  fi
  lease_json=$(dr_lease get) || dr_die 11 'ERROR lease-not-acquired'
  current_epoch=$(dr_json_field epoch "$lease_json") || dr_die 11 'ERROR lease-not-acquired'
  dr_dispatcher_a 1 || dr_die 40 'ERROR dispatcher-a-scale-failed'
  fence_sql="/* dr:fence_released */ SELECT count(*)=1 FROM jammy.site_lease_state WHERE site_id='$DR_SITE_A' AND epoch=$current_epoch AND holder AND NOT fenced AND renewed_at > clock_timestamp() - interval '10 seconds'"
  dr_wait_true "$DR_FENCE_TIMEOUT" dr_psql_a "$fence_sql" || dr_die 40 'ERROR fence-not-released'
fi

dr_start_a_apps || dr_die 50 'ERROR start-a-apps-failed'

rewind_rc=0
dr_rewind_b || rewind_rc=$?
if [[ $rewind_rc == 3 ]]; then
  if [[ $DR_A_LEASE_MODE == dynamodb ]]; then
    dr_standby_b || dr_die 50 'ERROR standby-b-failed'
  fi
  printf '%s\n' 'RECLONE PENDING: re-clone db-b2'
  exit 35
elif [[ $rewind_rc != 0 ]]; then
  dr_die 32 'ERROR rewind-b-failed'
fi
dr_start_pg_b || dr_die 33 'ERROR start-pg-b-failed'
check_streaming dr_psql_b || dr_die 33 'ERROR standby-b-not-streaming'
if [[ $DR_A_LEASE_MODE == dynamodb ]]; then
  dr_standby_b || dr_die 50 'ERROR standby-b-failed'
fi
printf '%s\n' FAILBACK_OK

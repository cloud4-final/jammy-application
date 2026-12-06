#!/usr/bin/env bash

export DR_SITE_A=jammy-a
export DR_SITE_B=jammy-b
export DR_HOLDER_A=A
export DR_HOLDER_B=B
export DR_A_LEASE_MODE=${STUB_A_MODE:-dynamodb}
export DR_LEASE_TABLE=jammy-lease
DR_EVIDENCE_DIR=${DR_EVIDENCE_DIR:?}
DR_CALLS=${DR_CALLS:?}
DR_STATE=${DR_STATE:?}
DR_FENCE_TIMEOUT=${DR_FENCE_TIMEOUT:-30}
DR_LAG_TIMEOUT=${DR_LAG_TIMEOUT:-30}
DR_STREAM_TIMEOUT=${DR_STREAM_TIMEOUT:-60}

dr_stub_call() {
  local name=$1
  shift
  {
    printf '%s' "$name"
    printf ' %s' "$@"
    printf '\n'
  } >>"$DR_CALLS"
  [[ ${STUB_FAIL:-} != "$name" ]]
}

dr_stub_state_load() {
  if [[ -f $DR_STATE/state.sh ]]; then
    # The file is generated only by this test stub from controlled test values.
    # shellcheck disable=SC1091
    source "$DR_STATE/state.sh"
  fi
}

dr_stub_state_save() {
  {
    printf 'STUB_HOLDER=%q\n' "${STUB_HOLDER:-A}"
    printf 'STUB_EPOCH=%q\n' "${STUB_EPOCH:-5}"
    printf 'STUB_A_RECOVERY=%q\n' "${STUB_A_RECOVERY:-t}"
    printf 'STUB_B_RECOVERY=%q\n' "${STUB_B_RECOVERY:-t}"
  } >"$DR_STATE/state.sh"
}

dr_lease() {
  local command='' arg='' holder='' previous=''
  local -a recorded=()
  while (($#)); do
    if [[ $1 == get || $1 == takeover || $1 == realign || $1 == drill-recreate ]]; then
      command=$1
      shift
      break
    fi
    shift
  done
  recorded=("$command" "$@")
  dr_stub_call dr_lease "${recorded[@]}" || return 1

  case "$command" in
    get)
      dr_stub_state_load
      printf '{"exists":true,"holder":"%s","epoch":%s,"expires_at":0}\n' \
        "${STUB_HOLDER:-A}" "${STUB_EPOCH:-5}"
      ;;
    takeover)
      dr_stub_state_load
      if [[ ${STUB_TAKEOVER_RC:-0} != 0 ]]; then
        return "$STUB_TAKEOVER_RC"
      fi
      previous=${STUB_HOLDER:-A}
      while (($#)); do
        arg=$1
        shift
        if [[ $arg == --holder ]]; then
          holder=$1
          shift
        fi
      done
      STUB_HOLDER=$holder
      export STUB_HOLDER
      dr_stub_state_save
      printf '{"holder":"%s","epoch":%s,"previous_holder":"%s","at":1000.5}\n' \
        "$holder" "${STUB_EPOCH:-5}" "$previous"
      ;;
    realign)
      dr_stub_state_load
      while (($#)); do
        arg=$1
        shift
        if [[ $arg == --to ]]; then
          STUB_EPOCH=$1
          export STUB_EPOCH
          shift
        fi
      done
      dr_stub_state_save
      printf '{"holder":"%s","epoch":%s}\n' "${STUB_HOLDER:-B}" "${STUB_EPOCH:-5}"
      ;;
    *)
      return 2
      ;;
  esac
}

dr_psql_stub() {
  local site=$1 sql=$2 tag
  if [[ $sql =~ /\*\ dr:([^[:space:]]+)\ \*/ ]]; then
    tag=${BASH_REMATCH[1]}
  else
    tag=unknown
  fi
  dr_stub_call "dr_psql_$site" "$tag" || return 1
  dr_stub_state_load

  case "$tag" in
    ping) printf '1\n' ;;
    clock) printf '2000.25\n' ;;
    epochs) printf '%s|%s\n' "${STUB_FALL:-4}" "${STUB_FOTHER:-4}" ;;
    in_recovery)
      if [[ $site == a ]]; then
        printf '%s\n' "${STUB_A_RECOVERY:-t}"
      else
        printf '%s\n' "${STUB_B_RECOVERY:-t}"
      fi
      ;;
    promote)
      if [[ $site == a ]]; then
        STUB_A_RECOVERY=f
        export STUB_A_RECOVERY
      else
        STUB_B_RECOVERY=f
        export STUB_B_RECOVERY
      fi
      dr_stub_state_save
      printf 't\n'
      ;;
    fence_released) printf '%s\n' "${STUB_FENCE:-t}" ;;
    b_fence_stale) printf '%s\n' "${STUB_B_STALE:-t}" ;;
    standby_streaming) printf '%s\n' "${STUB_STREAMING:-t}" ;;
    a_replicas_ready)
      if [[ ${STUB_A_CASCADE:-1} == 0 ]]; then
        printf 'f\n'
      else
        printf 't\n'
      fi
      ;;
    current_lsn) printf '0/3000000\n' ;;
    lsn_replayed) printf '%s\n' "${STUB_LAG_OK:-t}" ;;
    old_writes) printf '%s\n' "${STUB_OLD_WRITES:-0}" ;;
    *) printf '1\n' ;;
  esac
}

dr_psql_a() { dr_psql_stub a "$1"; }
dr_psql_b() { dr_psql_stub b "$1"; }

dr_preflight_b() { dr_stub_call dr_preflight_b; }
dr_dispatcher_b() { dr_stub_call dr_dispatcher_b "$@"; }
dr_dispatcher_a() { dr_stub_call dr_dispatcher_a "$@"; }
dr_has_s3_secret() {
  dr_stub_call dr_has_s3_secret || return 1
  [[ ${STUB_S3:-1} == 1 ]]
}
dr_activate_b() { dr_stub_call dr_activate_b "$@"; }
dr_standby_b() { dr_stub_call dr_standby_b; }
dr_stop_a_apps() { dr_stub_call dr_stop_a_apps; }
dr_start_a_apps() { dr_stub_call dr_start_a_apps; }
dr_a_apps_stopped() {
  dr_stub_call dr_a_apps_stopped || return 1
  [[ ${STUB_A_APPS_STOPPED:-1} == 1 ]]
}
dr_a_replicas_known() {
  dr_stub_call dr_a_replicas_known || return 1
  [[ ${STUB_A_FILE:-1} == 1 ]]
}
dr_a_replicas_ready() {
  local result
  result=$(dr_psql_a "/* dr:a_replicas_ready */ SELECT count(*) >= 1 FROM pg_stat_replication WHERE state='streaming' AND application_name IN ('db_a1','db_a2')") || return 1
  [[ $result == t ]]
}
dr_stop_pg_a() { dr_stub_call dr_stop_pg_a; }
dr_start_pg_a() { dr_stub_call dr_start_pg_a; }
dr_stop_pg_b() { dr_stub_call dr_stop_pg_b; }
dr_start_pg_b() { dr_stub_call dr_start_pg_b; }
dr_pg_b_stopped() { dr_stub_call dr_pg_b_stopped; }
dr_rewind_a() {
  dr_stub_call dr_rewind_a || return 1
  [[ ${STUB_REWIND_RC:-0} == 0 ]] || return "${STUB_REWIND_RC:-0}"
}
dr_rewind_b() {
  dr_stub_call dr_rewind_b || return 1
  [[ ${STUB_REWIND_RC:-0} == 0 ]] || return "${STUB_REWIND_RC:-0}"
}

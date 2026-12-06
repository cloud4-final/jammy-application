#!/usr/bin/env bash

dr_log() {
  local message=$* timestamp
  timestamp=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
  mkdir -p "${DR_EVIDENCE_DIR:?DR_EVIDENCE_DIR must be set}"
  printf '%s %s\n' "$timestamp" "$message" | tee -a "$DR_EVIDENCE_DIR/dr.log" >&2
}

dr_die() {
  local code=$1
  shift
  dr_log "$*"
  exit "$code"
}

dr_json_field() {
  local field=$1 json=$2
  python3 -c 'import json, sys; print(json.load(sys.stdin)[sys.argv[1]])' "$field" <<<"$json"
}

dr_pg_epochs() {
  local psql_fn=$1 site=$2 result all other
  local sql="/* dr:epochs */
SELECT (SELECT COALESCE(max(epoch),0) FROM (SELECT epoch FROM jammy.site_lease_state
          UNION ALL SELECT epoch FROM jammy.commands) e),
       (SELECT COALESCE(max(epoch),0) FROM jammy.site_lease_state WHERE site_id <> '$site');"
  result=$("$psql_fn" "$sql") || return 1
  IFS='|' read -r all other <<<"$result"
  [[ $all =~ ^[0-9]+$ && $other =~ ^[0-9]+$ ]] || return 1
  printf '%s %s\n' "$all" "$other"
}

dr_epoch_aligned() {
  local epoch=$1 all=$2 other=$3
  [[ $epoch =~ ^[0-9]+$ && $all =~ ^[0-9]+$ && $other =~ ^[0-9]+$ ]] || return 1
  ((10#$epoch > 10#$other && 10#$epoch >= 10#$all))
}

dr_wait_true() {
  local timeout_s=$1 psql_fn=$2 sql=$3 result
  local deadline=$((SECONDS + timeout_s))
  while :; do
    if result=$("$psql_fn" "$sql") && [[ $result == t ]]; then
      return 0
    fi
    ((SECONDS < deadline)) || return 1
    sleep 0.5
  done
}

dr_check_epoch() {
  local psql_fn=$1 site=$2 expected_holder=$3 allow_realign=$4
  local lease_json holder epoch epochs all other target

  lease_json=$(dr_lease get) || return 11
  holder=$(dr_json_field holder "$lease_json") || return 11
  epoch=$(dr_json_field epoch "$lease_json") || return 11
  if [[ $holder != "$expected_holder" ]]; then
    dr_log "ERROR lease-holder-mismatch expected=$expected_holder actual=$holder"
    return 11
  fi

  epochs=$(dr_pg_epochs "$psql_fn" "$site") || return 20
  read -r all other <<<"$epochs"
  if dr_epoch_aligned "$epoch" "$all" "$other"; then
    return 0
  fi

  dr_log "EPOCH MISALIGNED lease=$epoch pg_max=$all"
  printf 'EPOCH MISALIGNED lease=%s pg_max=%s\n' "$epoch" "$all"
  if [[ $allow_realign != 1 ]]; then
    printf 'REALIGN: lease.py realign --holder %s --from %s --to %s\n' \
      "$expected_holder" "$epoch" "$((all + 1))"
    return 20
  fi

  target=$((all + 1))
  if ! dr_lease realign --holder "$expected_holder" --from "$epoch" --to "$target"; then
    dr_log 'ERROR lease-realign-failed'
    return 21
  fi
  lease_json=$(dr_lease get) || return 21
  epoch=$(dr_json_field epoch "$lease_json") || return 21
  epochs=$(dr_pg_epochs "$psql_fn" "$site") || return 21
  read -r all other <<<"$epochs"
  dr_epoch_aligned "$epoch" "$all" "$other" || return 21
}

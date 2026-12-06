#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=ops/dr/tests/assert.sh
source "$(dirname "${BASH_SOURCE[0]}")/assert.sh"

RJ='STUB_HOLDER=B STUB_B_RECOVERY=f'
FB='STUB_HOLDER=B STUB_B_RECOVERY=f STUB_A_RECOVERY=t STUB_EPOCH=6 STUB_FALL=5 STUB_FOTHER=5'

run test_rejoin_order demote-a.sh "$RJ" rejoin
rc 0
out REJOINED
order 'dr_stop_a_apps' 'dr_stop_pg_a' 'dr_rewind_a' 'dr_start_pg_a' \
  'dr_psql_a standby_streaming' 'dr_start_a_apps'
ok

run test_rejoin_rewind_failure_stops demote-a.sh "$RJ STUB_FAIL=dr_rewind_a" rejoin
rc 32
count 'dr_start_pg_a' 0
ok

run test_rejoin_manual_reclone_required demote-a.sh "$RJ STUB_REWIND_RC=3" rejoin
rc 32
out 'RECLONE PENDING: re-clone db-main, then run rejoin --recloned'
count 'dr_start_pg_a' 0
count 'dr_start_a_apps' 0
ok

run test_rejoin_recloned_skips_rewind demote-a.sh "$RJ" rejoin --recloned
rc 0
count 'dr_stop_pg_a' 0
count 'dr_rewind_a' 0
count 'dr_start_a_apps' 1
ok

run test_rejoin_disabled_keeps_a_apps_stopped demote-a.sh "$RJ STUB_A_MODE=disabled" rejoin --recloned
rc 0
out 'A apps kept at 0: writeFence off'
count 'dr_start_a_apps' 0
ok

run test_failback_order demote-a.sh "$FB" failback
rc 0
out 'TAKEOVER at=1000.5 db=2000.25 epoch=6'
out FAILBACK_OK
order 'dr_dispatcher_b 0' 'dr_lease takeover --holder A --wait 30' 'dr_psql_b old_writes' \
  'dr_stop_pg_b' 'dr_psql_a promote' 'dr_dispatcher_a 1' 'dr_psql_a fence_released' \
  'dr_start_a_apps' 'dr_rewind_b' 'dr_start_pg_b' 'dr_standby_b'
file old-writes-b.txt 0
ok

run test_failback_lag_reverts demote-a.sh "$FB STUB_LAG_OK=f DR_LAG_TIMEOUT=1" failback
rc 34
count 'dr_psql_a promote' 0
order 'dr_start_pg_b' 'dr_lease takeover --holder B --wait 30' 'dr_dispatcher_b 1'
ok

run test_failback_manual_reclone_for_b demote-a.sh "$FB STUB_REWIND_RC=3" failback
rc 35
out 'RECLONE PENDING: re-clone db-b2'
count 'dr_start_pg_b' 0
count 'dr_standby_b' 1
ok

run test_failback_requires_a_replicas_streaming demote-a.sh "$FB STUB_A_CASCADE=0" failback
rc 10
out 'ERROR a-replicas-not-streaming'
count 'dr_dispatcher_b' 0
count 'dr_lease takeover' 0
ok

run test_failback_disabled_requires_b_confirmed_down demote-a.sh "$FB STUB_A_MODE=disabled" failback
rc 10
out 'ERROR b-not-confirmed-down'
count 'dr_dispatcher_b' 0
count 'dr_standby_b' 0
count 'dr_lease takeover' 0
ok

run test_failback_disabled_refuses_running_a_apps demote-a.sh "$FB STUB_A_MODE=disabled STUB_A_APPS_STOPPED=0" failback --b-confirmed-down
rc 10
out 'ERROR a-apps-running'
count 'dr_dispatcher_b' 0
ok

run test_failback_disabled_requires_a_replicas_file demote-a.sh "$FB STUB_A_MODE=disabled STUB_A_FILE=0" failback --b-confirmed-down
rc 10
out 'ERROR a-replicas-file-missing'
count 'dr_dispatcher_b' 0
ok

run test_failback_disabled_order demote-a.sh "$FB STUB_A_MODE=disabled" failback --b-confirmed-down
rc 0
out FAILBACK_OK
order 'dr_a_apps_stopped' 'dr_dispatcher_b 0' 'dr_standby_b' \
  'dr_lease takeover --holder A --wait 30' 'dr_psql_b b_fence_stale' \
  'dr_psql_a lsn_replayed' 'dr_stop_pg_b' 'dr_pg_b_stopped' \
  'dr_psql_a promote' 'dr_start_a_apps' 'dr_rewind_b' 'dr_start_pg_b'
count 'dr_dispatcher_a' 0
count 'dr_psql_a epochs' 0
count 'dr_standby_b' 1
ok

run test_failback_disabled_lag_reverts demote-a.sh "$FB STUB_A_MODE=disabled STUB_LAG_OK=f DR_LAG_TIMEOUT=1" failback --b-confirmed-down
rc 34
count 'dr_psql_a promote' 0
count 'dr_start_a_apps' 0
order 'dr_start_pg_b' 'dr_lease takeover --holder B --wait 30' 'dr_dispatcher_b 1' 'dr_activate_b'
ok

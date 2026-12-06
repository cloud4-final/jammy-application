#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=ops/dr/tests/assert.sh
source "$(dirname "${BASH_SOURCE[0]}")/assert.sh"

H='STUB_EPOCH=5 STUB_FALL=4 STUB_FOTHER=4'

run test_promote_order promote-b.sh "$H"
rc 0
out 'TAKEOVER at=1000.5 db=2000.25 epoch=5'
out 'PROMOTED epoch=5'
order 'dr_preflight_b' 'dr_has_s3_secret' 'dr_lease takeover --holder B --wait 30' \
  'dr_psql_b epochs' 'dr_psql_b promote' 'dr_psql_b epochs' 'dr_dispatcher_b 1' \
  'dr_psql_b fence_released' 'dr_activate_b'
count 'dr_activate_b no-s3' 0
ok

run test_promote_lease_held_changes_nothing promote-b.sh "$H STUB_TAKEOVER_RC=3"
rc 11
out 'ERROR lease-not-acquired'
count 'dr_psql_b promote' 0
count 'dr_dispatcher_b' 0
count 'dr_activate_b' 0
ok

run test_promote_requires_a_confirmed_down promote-b.sh "$H STUB_A_MODE=disabled"
rc 10
out 'ERROR a-not-confirmed-down'
count 'dr_lease' 0
ok

run test_promote_a_confirmed_down_proceeds promote-b.sh "$H STUB_A_MODE=disabled" --a-confirmed-down
rc 0
out 'PROMOTED epoch=5'
ok

run test_promote_detects_low_epoch promote-b.sh 'STUB_EPOCH=2 STUB_FALL=3 STUB_FOTHER=3'
rc 20
out 'EPOCH MISALIGNED lease=2 pg_max=3'
count 'dr_psql_b promote' 0
count 'dr_lease realign' 0
ok

run test_promote_realigns_with_flag promote-b.sh 'STUB_EPOCH=2 STUB_FALL=3 STUB_FOTHER=3' --realign
rc 0
out 'PROMOTED epoch=4'
count 'dr_lease realign --holder B --from 2 --to 4' 1
ok

run test_promote_equal_other_site_epoch_is_misaligned promote-b.sh 'STUB_EPOCH=3 STUB_FALL=3 STUB_FOTHER=3'
rc 20
out 'EPOCH MISALIGNED lease=3 pg_max=3'
ok

run test_promote_skips_promoted_db promote-b.sh "$H STUB_B_RECOVERY=f"
rc 0
count 'dr_psql_b promote' 0
ok

run test_promote_fence_not_released promote-b.sh "$H STUB_FENCE=f DR_FENCE_TIMEOUT=1"
rc 40
out 'ERROR fence-not-released'
count 'dr_activate_b' 0
ok

run test_promote_missing_s3_exits_nonzero promote-b.sh "$H STUB_S3=0"
rc 12
out 'ERROR s3-secret-missing: create Secret jammy-meter-s3 in namespace jammy on site B, or pass --allow-no-s3 to switch without archiver and portal-publisher'
count 'dr_lease' 0
count 'dr_psql_b promote' 0
count 'dr_dispatcher_b' 0
count 'dr_activate_b' 0
ok

run test_promote_allow_no_s3_scales_to_zero promote-b.sh "$H STUB_S3=0" --allow-no-s3
rc 0
out 'WARN s3-secret-missing: archiver and portal-publisher scaled to 0; archiving is delayed while JetStream buffers (raw maxAge 6h) and portal publish is paused'
grep -Fq 'WARN s3-secret-missing' "$DR_EVIDENCE_DIR/dr.log" || fail 'dr.log missing s3 warning'
count 'dr_activate_b no-s3' 1
ok

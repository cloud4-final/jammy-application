# Task 11 Part B: DynamoDB lease tool

## Scope and starting point

Implemented only `ops/dr/lease.py` and `ops/dr/tests/test_lease.py`, plus this evidence file. The requested branch was created from fetched `origin/ha-dr/integration` at `4a91533f1cadfb9a9a440cd7496bafb61590a6b5`. The plan snapshot names `5b47231` / `a8eef3d`; the intervening changes were Task 1 operations and evidence files and did not overlap Part B.

## Test-first record

Before `lease.py` existed, ran:

```sh
uv run --no-project --python 3.14.10 --with pytest==9.1.1 pytest ops/dr/tests/test_lease.py -q
```

It failed during collection as expected with `ModuleNotFoundError: No module named 'lease'` at `import lease` (exit 2). After implementation, the same command reported `......... [100%]` and `9 passed`.

## Targeted mutation checks

Temporarily broke one behavior at a time in `lease.py`, ran only the named test with `uv run --no-project --python 3.14.10 --with pytest==9.1.1 pytest ops/dr/tests/test_lease.py -q -k <test_name>`, then restored the source. Each test failed against its targeted defect:

| Test | Temporary defect | Observed failure |
|---|---|---|
| `test_takeover_of_expired_lease_increments_epoch` | Returned the old epoch after takeover | Expected epoch 5, received 4 |
| `test_takeover_refuses_unexpired_lease` | Allowed takeover without checking expiry | `DID NOT RAISE ConditionFailed` |
| `test_takeover_by_current_holder_changes_nothing` | Removed same-holder idempotency | Raised `ConditionFailed` instead of returning the current lease |
| `test_takeover_of_missing_item_starts_at_epoch_1` | Added zero to the missing item epoch | Stored epoch 0 instead of 1 |
| `test_takeover_renewal_during_takeover_fails_and_keeps_holder` | Omitted `expires_at` from the conditional write | `DID NOT RAISE ConditionFailed` after the renewal race |
| `test_takeover_retries_after_lost_race_when_lease_expires_again` | Returned on the first conditional failure | Raised instead of retrying the still-expired lease |
| `test_realign_sets_epoch_only_when_current_matches` | Omitted the current epoch condition | `DID NOT RAISE ConditionFailed` for a stale source epoch |
| `test_realign_requires_matching_holder` | Omitted the holder condition | `DID NOT RAISE ConditionFailed` for another holder |
| `test_drill_recreate_refuses_real_aws` | Disabled endpoint validation | `DID NOT RAISE ValueError` for an AWS endpoint |

All nine mutations exited with a test failure, and the source was restored before the final run. The final targeted suite then passed: `9 passed in 0.01s`.

## Additional checks

- `python3 ops/dr/lease.py --help` exited 0 and showed the four commands `get`, `takeover`, `realign`, and `drill-recreate`.
- An invalid `drill-recreate` endpoint returned exit 2 before the DynamoDB client initializer was called.
- `git diff --cached --check` and `git diff --check` were clean.
- No AWS, cluster, Docker, or VM operations were performed.

## Commit

- Implementation and tests: `7348a366d65dfac831690b4e655fb0b444391d95` (`feat(ops): conditional DynamoDB lease takeover and epoch realign tool`), with the required co-author trailer.
- The evidence file is committed separately after this implementation commit.

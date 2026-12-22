# Dispatcher

The dispatcher polls SQS when configured and processes accepted instructions as the PostgreSQL
advisory-lock leader. With DynamoDB enabled it also requires an active lease for its site.
The leader persists command IDs before sending and reuses them for pending commands after failover.
Command timeouts, stale epochs, and gateway errors are terminal.

The service is written in Go. Run it with `go run ./apps/dispatcher` from the repository root.
Configure the database, site, plant gateway, and lease using `contracts/ENV.md`.
`COMPLIANCE_TOLERANCE` defaults to `0.05` and controls the threshold described in spec §5.4.
The admin endpoints are on port 9090 by default.

The default DynamoDB item is `lease_id=db-primary`, with `holder` set to `SITE_ID`.
Set `LEASE_KEY_NAME=lease_name` and `LEASE_KEY_VALUE=active-site` for the legacy
table and item. `LEASE_HOLDER` overrides the holder value for an AWS-owned table.

A person moves the lease to another site with the AWS operator script
(`infra/aws/scripts/lease_ctl.py takeover` or `switch` in the infrastructure
repository). The dispatcher never takes over another site's lease.

The leader records each successful renewal in `jammy.site_lease_state`. When the
lease has gone without a successful renewal for `LEASE_FENCE_SECONDS` (10 by
default), it stops sending commands and draining SQS and marks the site fenced.
Use the same fence interval on writers with `WRITE_FENCE=true`. Those writers
require a fresh lease row for their own `SITE_ID`.

The lease holder receives and deletes messages on standard and FIFO SQS queues.
A separate goroutine long-polls 20 s for up to 10 messages, so a receive never
delays dispatch, and shutdown cancels the poll at once. The receiving client's
HTTP timeout (25 s) outlasts the poll; deletes and readiness use a client with a
5 s timeout. It records an instruction whose validity window has already ended as
expired and deletes the message after the database commit. A message whose
`valid_until` attribute (Unix seconds, set by the command router) has passed is
deleted without being stored and counted as `expired`. When the lease is lost or
a message fails, the rest of the batch is made visible again at once with
`ChangeMessageVisibilityBatch` (`VisibilityTimeout=0`).

Every queued message must carry the command router's signature in the
`X-Jammy-Key-Id`, `X-Jammy-Timestamp` and `X-Jammy-Signature` String message
attributes (names follow the `HMAC_*_HEADER` settings). The dispatcher verifies
them with the instruction-api keys (`HMAC_KEYS_FILE`) as a signature over
`POST /v1/instructions` and the exact body, before any database write. Queued
messages are legitimately older than the HTTP skew, so the timestamp may be up to
900 s (router `VALID_SEC`) plus `HMAC_MAX_SKEW_SECONDS` in the past and up to
`HMAC_MAX_SKEW_SECONDS` in the future. A missing attribute, unknown key, wrong
signature or out-of-range timestamp counts as `invalid`: the message is not
deleted and the queue redrives it to the DLQ. The warning log carries
`auth_error` (`missing_signature`, `unknown_key`, `bad_signature` or
`stale_timestamp`) and never a key or signature. With `SQS_QUEUE_URL` set and
no valid `HMAC_KEYS_FILE`, the dispatcher fails at startup.

In `dynamodb` mode `/livez` returns `503` when the lease loop has not begun an
attempt for `LEASE_LIVENESS_SECONDS` (20 by default).

## Allocation modes

`ALLOCATION_MODE` defaults to `proportional`. Setting `ALLOCATION_MODE=ranking`
enables curtailment ranking refresh and rank-order allocation without changing
`proportional` mode behavior or adding ranking queries when proportional mode is active.

In `ranking` mode:
- Solar assets (`profile = 'solar'`) are marked abnormal in `jammy.curtailment_ranking`
  for `no_telemetry` (missing, older than `ALLOCATION_STATE_MAX_AGE`, or more than
  `300s` in the future), `over_capacity` (solar incident within
  `RANKING_ABNORMAL_LOOKBACK`), `drop` (solar incident within
  `RANKING_ABNORMAL_LOOKBACK` not overlapping `[greatest(valid_from, sent_at), valid_until)`
  of an `acked` command), or `command_failed` (latest command with `sent_at IS NOT NULL`
  within `RANKING_ABNORMAL_LOOKBACK` ended in `timeout` or `error`).
- Normal assets are ranked `1..N` with uncurtailed plants first, then by earliest
  first-`acked` timestamp of the plant's latest curtailed instruction (`round_at`),
  breaking ties by `instruction_id`, cumulative `acked` `reduction_kw`, and
  `asset_id COLLATE "C"`. Abnormal assets have `rank_order = NULL` and are recorded
  in `jammy.allocation_exclusions` when within an instruction's scope.
- New `accepted` instructions are not claimed while an earlier `dispatched` or
  `partially_dispatched` instruction still has `valid_until > now()`. Normal assets
  are curtailed in rank order up to each plant's current output until
  `target_reduction_kw` is met. Ranking writes and claims run inside a `1s`
  `statement_timeout` transaction that re-checks leader generation, lease epoch,
  and lease freshness before commit.

See [the design plan §4](../../docs/plans/2026-11-30-ranking-and-operator-dashboard.md#4-순번표-규칙)
and [the review rulings](../../docs/plans/2026-11-30-ranking-and-operator-dashboard-rulings.md)
for the full specification.

## Control events

With `CONTROL_EVENTS_ENABLED=true` the dispatcher records its state changes in
`jammy.control_events` and publishes them to JetStream while its lease is active. A NATS outage
leaves rows unpublished and does not stop dispatching or change readiness. See the
[control event contract](../../contracts/CONTROL_EVENTS.md).

Run the tests with `go test -race ./apps/dispatcher/...`. Database tests start a
`postgres:17.12-trixie` container with Docker, or use the admin DSN in
`DISPATCHER_TEST_POSTGRES`. Relay tests start NATS the same way, or use
`DISPATCHER_TEST_NATS`.

## Python→Go test mapping

The Python service was replaced by this Go service. Each Python test maps to Go tests
(package `main` unless named).

| Python test | Go test |
| --- | --- |
| `test_dispatch.py::test_readyz_does_not_wait_for_leader_transaction` | `TestReadyzDoesNotWaitForLeaderTransaction` |
| `test_dispatch.py::test_readyz_checks_postgres_with_single_pool_connection` | `TestReadyzSingleConnection` |
| `test_dispatch.py::test_readyz_bounds_stalled_aws_checks` | `TestReadyzBoundsStalledAWSChecks` |
| `test_dispatch.py::test_dispatcher_rejects_invalid_env` | `TestRejectsInvalidEnv`, `TestAllocationModeInvalidRejected` |
| `test_dispatch.py::test_dispatch_cycle_retries_after_one_second` | `TestCycleRetriesAfterOneSecond` |
| `test_dispatch.py::test_dispatch_sends_and_records_ack` | `dispatch.TestDispatchSendsAndRecordsAck` |
| `test_dispatch.py::test_dispatch_terminal_statuses` | `dispatch.TestTerminalStatuses` |
| `test_dispatch.py::test_no_duplicate_commands_on_leader_switch` | `dispatch.TestNoDuplicateCommandsOnLeaderSwitch`, `dispatch.TestNoDuplicateCommandsOnLeaderSwitchRanking` |
| `test_dispatch.py::test_ranked_dispatch_uses_rank_and_records_in_scope_exclusions` | `dispatch.TestRankedDispatchUsesRankAndRecordsInScopeExclusions` |
| `test_dispatch.py::test_ranked_dispatch_waits_for_previous_window_and_rotates_acked_plants` | `dispatch.TestRankedDispatchWaitsForPreviousWindowAndRotatesAckedPlants` |
| `test_dispatch.py::test_refresh_requires_ranking_mode_and_active_leadership` | `dispatch.TestRefreshRequiresRankingModeAndActiveLeadership` |
| `test_dispatch.py::test_ranked_claim_rolls_back_when_fenced` | `dispatch.TestRankedClaimRollsBackWhenFenced` |
| `test_dispatch.py::test_lease_lost_stops_sending` | `dispatch.TestLeaseLostStopsSending` |
| `test_dispatch.py::test_expire_preserves_terminal_statuses` | `dispatch.TestExpirePreservesTerminal` |
| `test_dispatch.py::test_allocation_ignores_stale_state` | `dispatch.TestAllocationIgnoresStaleState` |
| `test_dispatch.py::test_send_creates_client_span_and_injects_traceparent` | `dispatch.TestSendClientSpanTraceparent` |
| `test_dispatch.py::test_sqs_loop_backs_off_one_second_after_errors` | `TestDrainLoopBacksOffOneSecondAfterErrors` |
| `test_dispatch.py::test_sqs_loop_waits_while_not_lease_holder` | `TestDrainLoopWaitsWhileNotLeaseHolder` |
| `test_lease.py::test_lease_disabled_is_active_epoch_zero` | `lease.TestLeaseDisabled` |
| `test_lease.py::test_lease_env_controls_aws_item_and_holder` | `lease.TestLeaseEnvControlsItemAndHolder` |
| `test_lease.py::test_readiness_uses_fresh_observation_during_tick` | `lease.TestReadinessUsesFreshObservationDuringTick`, `lease.TestReadinessIgnoresFailedTickDuringTick` |
| `test_lease.py::test_lease_renew_and_lose` | `lease.TestLeaseRenewAndLose` |
| `test_lease.py::test_lease_no_auto_acquire_on_site_b` | `lease.TestNoAutoAcquireOnSiteB` |
| `test_lease.py::test_expired_own_lease_renews_without_changing_epoch` | `lease.TestLeaseRenewAfterExpiryKeepsEpoch` |
| `test_lease.py::test_tick_leaves_other_sites_lease_untouched` | `lease.TestTickLeavesOtherSitesLeaseUntouched` |
| `test_lease.py::test_takeover_between_read_and_renewal_rejects_stale_write` | `lease.TestTakeoverBetweenReadAndRenewalRejectsStaleWrite` |
| `test_lease.py::test_automatic_create_does_not_overwrite_item_created_after_read` | `lease.TestAutomaticCreateDoesNotOverwriteItemCreatedAfterRead` |
| `test_lease.py::test_dispatcher_restart_renews_expired_own_lease_and_publishes_unfenced` | `dispatch.TestLeaderPublishesRenewalAndFence` |
| `test_lease.py::test_same_site_leader_switch_keeps_lease` | `lease.TestSameSiteLeaderSwitchKeepsLease` |
| `test_livez.py::test_livez_detects_stalled_renewal_and_recovers_during_aws_errors` | `TestLivezDetectsStalledLeaseLoop`, `TestLivezServesLiveness` |
| `test_livez.py::test_standby_livez_stays_healthy` | `TestRenewLoopMarksEveryAttempt`, `TestLivezDetectsStalledLeaseLoop` |
| `test_livez.py::test_livez_limit_shorter_than_lease_ttl_is_rejected` | `TestLivenessMinimumRejected` |
| `test_allocate.py::test_allocation_cases` | `allocate.TestAllocationCases` |
| `test_allocate.py::test_allocation_never_exceeds_power` | `allocate.TestAllocationNeverExceedsPower` |
| `test_allocate.py::test_allocation_sum_equals_target_when_enough` | `allocate.TestAllocationSumEqualsTarget` |
| `test_compliance.py::test_compliance_tolerance_config` | `compliance.TestComplianceToleranceConfig` |
| `test_compliance.py::test_compliance_verdict` | `compliance.TestComplianceVerdict` |
| `test_sqs_fencing.py::test_fifo_drain_only_receives_as_holder_and_deletes_after_committing_expired` | `sqsdrain.TestDrainOnlyAsHolderDeletesAfterCommit` |
| `test_sqs_fencing.py::test_sqs_drain_treats_nul_bytes_as_invalid_without_querying_postgres` | `sqsdrain.TestSQSNulBytesInvalidWithoutPostgres` |
| `test_sqs_fencing.py::test_sqs_drain_discards_messages_past_the_router_valid_until` | `sqsdrain.TestExpiredValidUntilDeleted` |
| `test_sqs_fencing.py::test_sqs_read_timeout_outlasts_the_long_poll` | `sqsdrain.TestReceiveTimeoutOutlastsLongPoll` |
| `test_sqs_fencing.py::test_sqs_drain_tolerates_missing_message_attributes` | `sqsdrain.TestRouterExpiryToleratesMissingAttributes` |
| `test_sqs_fencing.py::test_cancelled_long_poll_does_not_block_and_runs_in_a_daemon_thread` | `sqsdrain.TestDrainStopsPromptlyOnShutdown`, `TestDrainStopsPromptlyOnShutdown` |
| `test_sqs_fencing.py::test_sqs_drain_uses_receiver_for_long_poll_and_client_for_short_calls` | `sqsdrain.TestReceiverUsedForLongPollAndQueueForShortCalls` |
| `test_sqs_fencing.py::test_sqs_drain_releases_remaining_messages_on_lease_loss` | `sqsdrain.TestVisibilityResetOnLeaseLoss`, `sqsdrain.TestVisibilityResetInBatchesOfTen` |
| `test_sqs_fencing.py::test_sqs_drain_stops_on_first_error_and_releases_failed_and_later_messages` | `sqsdrain.TestInsertFailureReleasesFailedAndLaterMessages` |
| `test_sqs_fencing.py::test_sqs_drain_ignores_visibility_reset_client_error` | `sqsdrain.TestVisibilityResetErrorIgnored` |
| `test_sqs.py::test_sqs_drain_inserts_idempotently_and_deletes` | `sqsdrain.TestSQSDrainIdempotentAndDeletes` |
| `test_leader.py::test_only_one_leader` | `leader.TestOnlyOneLeader` |
| `test_leader.py::test_generation_increments_on_takeover` | `leader.TestGenerationIncrementsOnTakeover` |
| `test_leader.py::test_release_unlocks_before_close` | `leader.TestReleaseUnlocksBeforeClose` |
| `test_leader.py::test_leader_ping_reports_health_and_releases_on_error` | `leader.TestLeaderPingReportsHealthAndReleasesOnError` |
| `test_fence.py::test_fence_interval_must_be_shorter_than_ttl` | `lease.TestFenceIntervalShorterThanTTL` |
| `test_fence.py::test_unpublished_renewal_retries_only_while_fresh` | `dispatch.TestUnpublishedRenewalRetriesOnlyWhileFresh` |
| `test_fence.py::test_leader_fences_during_stalled_renewal_and_recovers` | `dispatch.TestLeaderFencesDuringStalledRenewalAndRecovers` |
| `test_fence.py::test_leader_publishes_renewal_and_fence_to_postgres` | `dispatch.TestLeaderPublishesRenewalAndFence` |
| `test_metrics.py::test_dispatcher_metrics_expose_expected_names_labels_and_buckets` | `TestMetricsNamesLabelsBuckets` |
| `test_metrics.py::test_leader_and_lease_gauges_do_not_flicker_to_zero_during_checks` | `TestGaugesDoNotFlicker` |
| `test_ranking.py::test_ranking_schema_constraints` | `ranking.TestRankingSchemaConstraints` |
| `test_ranking.py::test_ranks_by_first_ack_per_round_then_id_total_and_asset` | `ranking.TestRanksByFirstAckPerRoundThenIDTotalAndAsset` |
| `test_ranking.py::test_ranking_excludes_abnormal_solar_assets` | `ranking.TestRankingExcludesAbnormalSolarAssets` |
| `test_ranking.py::test_refresh_preserves_unchanged_updated_at_and_removes_deleted_assets` | `ranking.TestRefreshPreservesUnchangedUpdatedAtAndRemovesDeletedAssets` |
| `test_control_events.py::test_control_events_schema` | `controlevents.TestControlEventsSchema` |
| `test_control_events.py::test_sqs_drain_events` | `sqsdrain.TestSQSDrainEvents` |
| `test_control_events.py::test_dispatch_events` | `dispatch.TestDispatchEvents`, `dispatch.TestRankedAllocationEventListsExclusions` |
| `test_control_events.py::test_resumed_dispatch_reuses_command_without_second_allocation` | `dispatch.TestResumedDispatchReusesCommandWithoutSecondAllocation` |
| `test_control_events.py::test_superseded_command_result_writes_no_event` | `dispatch.TestSupersededCommandResultWritesNoEvent` |
| `test_control_events.py::test_ranking_events_only_on_change` | `ranking.TestRankingEventsOnlyOnChange` |
| `test_control_events.py::test_fenced_ranking_refresh_writes_no_event` | `dispatch.TestFencedRankingRefreshWritesNoEvent` |
| `test_control_events.py::test_expire_events` | `dispatch.TestExpireEvents` |
| `test_control_events.py::test_relay_publishes_rows_and_marks_them` | `controlevents.TestRelayPublishesRowsAndMarksThem` |
| `test_control_events.py::test_relay_keeps_rows_during_outage` | `controlevents.TestRelayKeepsRowsDuringOutage` |
| `test_control_events.py::test_relay_republishes_after_failed_mark_without_duplicates` | `controlevents.TestRelayRepublishesAfterFailedMarkWithoutDuplicates` |
| `test_control_events.py::test_relay_without_active_lease_publishes_nothing` | `controlevents.TestRelayWithoutActiveLeasePublishesNothing` |
| `test_control_events.py::test_relay_purges_only_old_published_rows` | `controlevents.TestRelayPurgesOnlyOldPublishedRows` |
| `test_control_events.py::test_relay_reports_backlog_while_nats_is_unreachable_at_start` | `controlevents.TestRelayReportsBacklogWhileNATSIsUnreachableAtStart` |
| `test_control_events.py::test_relay_run_publishes_and_survives_errors` | `controlevents.TestRelayRunPublishesAndSurvivesErrors` |
| `test_control_events.py::test_blocked_publish_does_not_block_dispatch` | `controlevents.TestBlockedPublishDoesNotBlockWrites` |
| `test_control_events.py::test_serve_rejects_invalid_control_event_settings` | `TestControlEventSettings` |
| `test_control_events.py::test_dispatcher_process_with_control_events` | `TestRunWithControlEventsAndUnreachableNATS` |
| `test_control_events.py::test_contract_examples_match_published_envelopes` | `controlevents.TestContractExamplesMatchPublishedEnvelopes` |
| `test_control_events.py::test_relay_stops_batch_when_lease_is_lost` | `controlevents.TestRelayStopsBatchWhenLeaseIsLost` |

Each cycle skips instructions already considered in that cycle. An instruction
waiting for active curtailment stays eligible for a later cycle while other
instructions can proceed. Pending gauges track due, unexpired instructions on
the active leader. Filter the gauges by the active leader and lease gauges.

`DISPATCH_BATCH_ENABLED` defaults to `false`. When enabled, the dispatcher
allocates at most 100 instructions within one cycle, then sends in claim order
per asset with at most eight assets sending concurrently. The next cycle
reclaims unfinished instructions through their existing command IDs.

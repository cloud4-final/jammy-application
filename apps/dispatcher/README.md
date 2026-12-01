# Dispatcher

The dispatcher polls SQS when configured and processes accepted instructions as the PostgreSQL
advisory-lock leader. With DynamoDB enabled it also requires an active lease for its site.
The leader persists command IDs before sending and reuses them for pending commands after failover.
Command timeouts, stale epochs, and gateway errors are terminal.

Run the service with `uv run --package dispatcher python -m dispatcher.main` from the repository root.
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
It records an instruction whose validity window has already ended as expired
and deletes the message after the database commit.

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

Run the tests with `uv run --package dispatcher pytest apps/dispatcher -q`.
They use Docker for PostgreSQL, DynamoDB Local, ElasticMQ, and NATS.

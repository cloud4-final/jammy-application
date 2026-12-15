# Go processor

Run with `SITE_ID`, `DATABASE_URL` or `DATABASE_URL_FILE`, and the migrated
JAMMY schema. JetStream also requires `NATS_URL` and `NATS_STREAMS`. In
`PIPELINE_MODE=direct-db`, apply migration 0002 for the xid8 cursor.
With `WRITE_FENCE=true`, apply migration 0003 to create
`jammy.site_lease_state`.

In JetStream mode one pull is committed in one PostgreSQL transaction. Each
batch is claimed before aggregation and acknowledged after commit. Direct DB
commits aggregates and the cursor update together. Both modes write minute
summaries and incidents in the aggregation transaction. The processor
coalesces committed readings by routing key and upserts the newest values
every `STATE_FLUSH_SECONDS`. The admin port serves `/livez`,
`/readyz`, and `/metrics`. See [ENV.md](../../contracts/ENV.md) for tuning.

## `latest_state` crash loss and deferral

In-memory `latest_state` entries (newest committed reading per routing key since
the last successful flush) are lost on a crash, OOM, or `SIGKILL` (graceful
shutdown runs `flushAtShutdown`). Because failed flushes are re-queued and
retried, the loss window can exceed one `STATE_FLUSH_SECONDS` interval (`1`s
default). JetStream redelivery does not recover lost `latest_state` updates:
in `jetstream` mode, each batch is claimed in `processed_batches`, committed,
and acknowledged independently of flushing, so a redelivered batch is skipped
as a duplicate without re-running `CoalesceLatest`.

Measured bounds and unmeasured gaps (Site A, 4 `solar` keys):
- Observed stream-level arrival p99 is `5.09s` (`raw-a1` `5.089s`, `raw-a2`
  `5.091s` over 48 intervals each in a 240s `/jsz` poll), giving ~`6.1s`
  estimated recovery with a `1`s flush when flushes succeed.
- 24h `summary_1m` per-minute approximation (`60.0/count`) shows p50 `5s` and
  p99 `5.45s` (`5.4545s`, avg `5.002s`).
- Event-level recovery p99 and exact allocation error across minute boundaries
  are **unmeasured**: `jammy.raw_events` has 0 rows in `jetstream` mode and raw
  JetStream streams use `interest` retention (messages are deleted after ACK).
  Using 24h `summary_1m` per-minute `(max - min)` range as a conservative bound,
  the 4 `solar` keys sum to `1.67` kW (p99) and `20.51` kW (max).
- Reader-side guard: the dispatcher accepts `latest_state` readings up to
  `ALLOCATION_STATE_MAX_AGE` (`900s` after PR #105), treating older readings as
  `no_telemetry` (zero output).
- Same-tx upsert benchmark was inconclusive (`0` deadlocks/serialization
  errors, but `+125%` p99 at `keys=4, writers=4` in `10s` x3 medians vs.
  the opposite direction in one `30s` run). A change to same-tx upsert is
  deferred until the typical curtailment target size (kW) is known: the 1%
  allocation error threshold holds if the target is `>= 167 kW` by the p99
  range bound, or `>= 2,051 kW` by the max range bound.

Run `go test -race ./apps/processor-go/...` with Docker running.

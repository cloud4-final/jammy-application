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
and acknowledged independently of flushing; even if a crash occurs after
`Commit` and before ACK and JetStream redelivers the batch, the
`processed_batches` duplicate-claim path skips `CoalesceLatest`, so the
stored value is only restored after a later event for the same routing key
and a successful flush.

Observed values, estimates, and unmeasured gaps (Site A, 4 `solar` keys):
- Observed stream-level arrival p99 is `5.09s` (`raw-a1` `5.089s`, `raw-a2`
  `5.091s` over 48 intervals each in a 240s `/jsz` poll); with a `1`s flush,
  ~`6.1s` is an estimate valid only for that Site A 240s stream sample and a
  successful flush.
- 24h `summary_1m` per-minute approximation (`60.0/count`) shows p50 `5s` and
  p99 `5.45s` (`5.4545s`, avg `5.002s`).
- Event-level recovery p99, real allocation error across minute boundaries,
  and the G1 criterion are **not confirmed** (unmeasured): `jammy.raw_events`
  has 0 rows in `jetstream` mode and raw JetStream streams use `interest`
  retention (messages are deleted after ACK). Observed 24h `summary_1m`
  per-minute `(max - min)` range sums across the 4 `solar` keys are `1.67` kW
  (sum of per-key p99s) and `20.51` kW (sum of per-key maxes); these do not
  bound error across minute boundaries.
- Reader-side guard: the dispatcher already defaults `ALLOCATION_STATE_MAX_AGE`
  to `900s` (`apps/dispatcher/main.go:121`; PR #105 moves that default to a
  shared constant and aligns the dashboard), treating older readings as
  `no_telemetry` (zero output).
- Same-tx upsert benchmark was inconclusive (`0` deadlocks/serialization
  errors, but `+125%` p99 at `keys=4, writers=4` in `10s` x3 medians vs.
  the opposite direction in one `30s` run). A change to same-tx upsert is
  deferred until the typical curtailment target size (kW) is known; the
  reference thresholds (observed range sum / 1%) are `167 kW` (by p99 range
  sum) and `2,051 kW` (by max range sum), while actual compliance with the 1%
  criterion remains unconfirmed.

Run `go test -race ./apps/processor-go/...` with Docker running.

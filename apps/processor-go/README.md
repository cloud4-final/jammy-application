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

- **Crash loss**: in-memory latest values per routing key since the last successful flush are lost on crash/OOM/`SIGKILL` (`flushAtShutdown` runs on graceful stop). Failed flushes are re-queued, so the window can exceed one `STATE_FLUSH_SECONDS` (`1s` default).
- **Redelivery**: an event whose batch is already claimed in `processed_batches` is skipped as a duplicate (claims older than 1 day are pruned, `store.go:92-94`). A later event overwrites DB `latest_state` only if its `event_time` is newer (`store.go:304-308`); a successful flush alone does not guarantee an update.
- **Site A observations (4 `solar` keys)**: `raw_events` is empty and raw streams use `interest` retention (every interested consumer must ACK before deletion). A 240s `/jsz` poll (48 intervals/stream) measured stream arrival p99 `5.09s` (`raw-a1` `5.089s`, `raw-a2` `5.091s`); `+ 1s` flush gives a `~6.1s` estimate (assumes next message carries that key; excludes processing delay and restart time). 24h `summary_1m` (`60.0/count`) showed p50 `5s`, p99 `5.45s` (`5.4545s`, avg `5.002s`), and `(max - min)` range sums `1.67` kW (p99) and `20.51` kW (max).
- **Unconfirmed**: key-level recovery and minute-boundary error were not measured, and the representative curtailment target is unknown, so the G1 criterion is unconfirmed (`167`/`2,051 kW` are arithmetic only: observed range sums / `0.01`).
- **Same-tx deferral**: bench had `0` deadlocks/serialization errors, with `keys=4, writers=4` p99 `+125%` (`10s`×3 medians) vs. `255.3→47.19ms` (`30s`×1). Same-tx is deferred until those unconfirmed items are known.
- **Dispatcher guard**: default `ALLOCATION_STATE_MAX_AGE` is `900s` (`apps/dispatcher/main.go:121`); stale values get `no_telemetry` and zero allocation in `ranking` (`ranking.go:117-118,195-197`) and weight `0` in `proportional` (`dispatch/dispatcher.go:423-435,471-476`).

Run `go test -race ./apps/processor-go/...` with Docker running.

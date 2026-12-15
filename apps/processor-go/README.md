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

- **Crash loss**: in-memory latest values per routing key since the last successful flush are lost on crash/OOM/`SIGKILL`. Graceful stop runs `flushAtShutdown` (`main.go:530-547`), which also loses pending values if the store is fenced (`leasefence.ErrFenced`, returns `nil` without writing) or if the shutdown deadline passes (returns the error). Failed flushes are re-queued, so the window can exceed one `STATE_FLUSH_SECONDS` (`1s` default).
- **Redelivery**: an event whose batch is already claimed in `processed_batches` is skipped as a duplicate (claims older than 1 day are pruned when that consumer's `Prepare` runs, `store.go:43-54,92-94`). A later event overwrites DB `latest_state` only if its `event_time` is newer (`store.go:304-308`); a successful flush alone does not guarantee an update.
- **Site A observations**: `raw_events` is empty and raw streams use `interest` retention (ACK-based deletion happens once every interested consumer has ACKed; the stream retention limits also apply). A stream-level 240s `/jsz` poll (48 intervals/stream, not a per-key arrival-interval sample) measured arrival p99 `5.09s` (`raw-a1` `5.089s`, `raw-a2` `5.091s`); `+ 1s` flush gives a `~6.1s` estimate assuming the very next stream message contains an event for that key with a newer `event_time` than the DB value and the next-interval flush after processing succeeds (excluding processing delay and restart time). For the 4 `solar` keys in 24h `summary_1m`, `60.0/count` showed p50 `5s`, p99 `5.45s` (`5.4545s`, avg `5.002s`), and the sum of per-key within-minute `(max - min)` p99/max was `1.67`/`20.51` kW.
- **Unconfirmed**: key-level recovery and minute-boundary error were not measured, and the representative curtailment target is unknown, so the G1 criterion is unconfirmed (`167`/`2,051 kW` are arithmetic only: observed range sums / `0.01`).
- **Same-tx deferral**: bench had `0` deadlocks/serialization errors, with `keys=4, writers=4` p99 `+125%` (`10s`×3 medians) vs. `255.3→47.19ms` (`30s`×1). Same-tx is deferred until those unconfirmed items are known.
- **Dispatcher guard**: default `ALLOCATION_STATE_MAX_AGE` is `900s` (`apps/dispatcher/main.go:121`). The freshness check runs in initial allocation (`allocate`, `dispatch/dispatcher.go:315-316,415-438`: `no_telemetry` and zero allocation in `ranking` at `ranking.go:92,117-118,195-197,254-258,276`; weight `0` in `proportional` at `dispatch/dispatcher.go:433-438,471-476`) and in periodic ranking refresh (`RefreshRanking`, `apps/dispatcher/main.go:750`, `dispatch/dispatcher.go:273-285`, `ranking.go:203-212`). Resending already-allocated `pending` commands in `DispatchOne`/`claim`/`send` (`dispatch/dispatcher.go:161-201,300-316`, `dispatch/send.go:51-81`) does not re-check `latest_state` freshness.

Run `go test -race ./apps/processor-go/...` with Docker running.

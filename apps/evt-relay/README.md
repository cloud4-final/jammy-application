# evt-relay

Publishes changes of seven A-main tables to the JetStream streams
`evt-instruction`, `evt-sequence`, and `evt-status`. Run with `SITE_ID`,
`DATABASE_URL` or `DATABASE_URL_FILE`, `NATS_URL`, and the migrated JAMMY
schema including migration 0007 (`jammy.evt_relay_cursor`). Run one replica.

| class | stream | subject | tables |
| --- | --- | --- | --- |
| `instruction` | `evt-instruction` | `jammy.evt.instruction.<site>` | instructions, commands, compliance |
| `sequence` | `evt-sequence` | `jammy.evt.sequence.<site>` | leader_generation, site_lease_state |
| `status` | `evt-status` | `jammy.evt.status.<site>` | summary_1m, incidents |

Each poll reads rows by row `xmin` below the snapshot frontier
(`pg_snapshot_xmin`) in one REPEATABLE READ transaction. It publishes one
message per row and advances the cursor only after every ack. A message is the
full row state, not a transition. Delivery is at least once; `Nats-Msg-Id`
removes duplicates inside the stream duplicate window. DELETE, TRUNCATE, and
partition DROP are not detected. `summary_1m` is read only for
`minute >= now() - EVT_SUMMARY_LOOKBACK`.

Streams are create-only. With `EVT_CREATE_STREAMS=false` (default), a missing
stream keeps `/readyz` at 503 and the relay checks again every 30 seconds. An
existing stream that does not capture the relay subject stops the process.
Other differences in an existing stream only log a warning.

The admin port serves `/livez`, `/readyz` (checks `database`, `nats`,
`streams`), and `/metrics`. See [EVENTS.md](../../contracts/EVENTS.md) for the
message contract and [ENV.md](../../contracts/ENV.md) for settings.

After PITR or any restore that moves xids back, delete this relay's rows in
`jammy.evt_relay_cursor` and restart with `EVT_START_MODE=all`.

Run `go test -race ./apps/evt-relay/...`. The integration tests in
`internal/relay` run when `EVT_TEST_DATABASE_URL` (a PostgreSQL user that can
create databases) and `EVT_TEST_NATS` (a disposable JetStream server; the tests
delete `evt-*` streams) are set.

# Control events for B1

With `CONTROL_EVENTS_ENABLED=true`, instruction-api and dispatcher write each control state
change to the `jammy.control_events` outbox in the same SQL statement as the change. The
dispatcher publishes committed rows to the site's JetStream stream while it holds an active
lease. This contract ends at that stream. Replication to B1 and the B1 consumer are separate work.

## Delivery

- Delivery is at least once. A row is marked published only after the PubAck.
- JetStream removes duplicates by `Nats-Msg-Id` within its 2-minute window. Consumers must
  also deduplicate by `event_id`.
- Publish order is not guaranteed. `seq` increases within one site database, can have gaps and
  can differ from commit order.
- `jammy.compliance` verdicts are not published. B1 recomputes them from telemetry.
- Published rows stay in the database for 7 days. Unpublished rows are never deleted.

## Subject, headers and stream

- Subject: `jammy.control.<stream>.<event_type>`, for example
  `jammy.control.control-jammy-a.command.result`.
- Headers: `Nats-Msg-Id: <event_id>`, `Content-Type: application/json`,
  `Jammy-Event-Type: <event_type>`.
- Stream: `CONTROL_EVENTS_STREAM` with subjects `jammy.control.<stream>.>`, file storage,
  `CONTROL_EVENTS_REPLICAS` replicas (default 1), limits retention, discard new, no compression, a 2-minute duplicate window,
  `CONTROL_EVENTS_MAX_AGE` and `CONTROL_EVENTS_MAX_BYTES`. The dispatcher creates it when missing without modifying an existing stream.

## Envelope

UTF-8 JSON. One example per type is in
[control_event_cases.json](testdata/control_event_cases.json).

| Field | Representation |
| --- | --- |
| `schema_version` | Integer `1` |
| `event_id` | UUID string |
| `seq` | Integer outbox identity |
| `event_type` | One of the types below |
| `site_id` | `SITE_ID` of the writing service |
| `occurred_at` | Time the row was written |
| `instruction_id` | String; `null` for `ranking.updated` |
| `generation` | Leader generation; `null` for `instruction.received` and for the expiry of a redelivered SQS message |
| `epoch` | Lease epoch. `instruction.received` carries the request's `X-Jammy-Lease-Epoch` when present, otherwise `null`. Also `null` for the expiry of a redelivered SQS message. |
| `data` | Object described below |

All times are UTC RFC 3339 with milliseconds (`...Z`). kW values are strings with three decimals.

## Event types

| `event_type` | When | `data` |
| --- | --- | --- |
| `instruction.received` | A new instruction is stored from HTTPS or SQS | `status` (`accepted`, `expired`), `source` (`https`, `sqs`), `target_reduction_kw`, `valid_from`, `valid_until`, `routing_keys` (array or `null`), `body_sha256` |
| `instruction.allocated` | An accepted instruction is allocated, once | `allocation_mode`, `commands` [`command_id`, `asset_id`, `reduction_kw`], `exclusions` [`asset_id`, `reasons`] |
| `command.result` | A command result is recorded | `command_id`, `asset_id`, `reduction_kw`, `status` (`acked`, `stale_epoch`, `timeout`, `error`), `sent_at`, `acked_at` |
| `instruction.status` | An instruction becomes dispatched or expires | `status` (`dispatched`, `partially_dispatched`, `expired`), `previous_status` |
| `ranking.updated` | A ranking refresh changes at least one row | `rows` [`asset_id`, `rank_order`, `cumulative_reduction_kw`, `last_curtailed_round_at`, `last_acked_at`, `abnormal`], the whole table |

## Consuming at B1

- Replicate the `control-<siteId>` stream into B1 JetStream with `sources` or a mirror, filtered
  by `jammy.control.>`. A link outage longer than the stream's `MaxAge` (default 168h) loses events.
- Read with a durable pull consumer, deduplicate by `event_id`, then store.
- Reconcile by `instruction_id`, `asset_id` and the applied window
  `[greatest(valid_from, sent_at), valid_until)`. Telemetry `routing_key` equals `asset_id`.
- After a failover the other site publishes with the same subject rules and its own `site_id`.
  The same `command_id` can arrive from both sites, so pick the final result by
  `(command_id, status)`.

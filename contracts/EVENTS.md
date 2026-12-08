# Change events (`evt-*`)

`evt-relay` publishes row changes from seven site A PostgreSQL tables to site A JetStream. The existing NATS mirror or leafnode carries the streams to B1. This document is the contract for B1 consumers, such as the B1 Airflow team.

## Streams and subjects

| Class | Stream | Subject | Tables |
| --- | --- | --- | --- |
| `instruction` | `evt-instruction` | `jammy.evt.instruction.<site>` | `instructions`, `commands`, `compliance` |
| `sequence` | `evt-sequence` | `jammy.evt.sequence.<site>` | `leader_generation`, `site_lease_state` |
| `status` | `evt-status` | `jammy.evt.status.<site>` | `summary_1m`, `incidents` |

`<site>` for site A is `a`, set with the required `EVT_SUBJECT_SITE`. B1 reads mirror streams. The B1 NATS operator chooses the mirror names.

## Delivery semantics

- Delivery is at-least-once. The same content can arrive more than once.
- Each message is the **full state** of one row at read time. It is not a transition log. Intermediate states can merge and not appear.
- Within one subject, messages for one table are published in ascending `src_xid` order. There is no order between different tables. For example, a `commands` message can arrive before its `instructions` message.
- Consumer rule (required): for each `(table, key)`, compare `src_xid` as an **unsigned 64-bit integer**. Apply a message only when its `src_xid` is greater than the stored value. Drop it when it is equal or smaller. When `db_epoch` changes, restart version comparison for that site.
- Recommended B1 consumer: durable pull, `AckPolicy=Explicit`, `DeliverPolicy=All`. Use a subject filter for only the classes you need.
- Not detected: `DELETE`, `TRUNCATE`, and partition `DROP`. The applications do not delete rows from these seven tables.
- `summary_1m`: a change to a row whose `minute` is more than `EVT_SUMMARY_LOOKBACK` (default `2h`) older than the relay clock is not published.
- Retention: a consumer that stays down longer than the stream `MaxAge` (currently 3 days) loses data. Ask the site A operator for a backfill (delete the cursor rows and run with `EVT_START_MODE=all`). A backfill covers only the rows that remain in the database.
- Compatibility: fields can be added within the same `schema` (`jammy.evt.v1`). Consumers ignore unknown fields. Removing, renaming, or retyping a field requires `jammy.evt.v2`.

## Message

Each message is one row. Example (`commands`):

```json
{
  "schema": "jammy.evt.v1",
  "site": "a",
  "class": "instruction",
  "table": "commands",
  "op": "upsert",
  "key": {"instruction_id": "I-20261203-0001", "asset_id": "asset-007"},
  "src_xid": "184467",
  "db_epoch": "7442191866023114771",
  "captured_at": "2026-12-03T07:15:02.481233Z",
  "row": {
    "command_id": "4c1d7c2e-6a0b-4f43-9a51-3d2c0b9f1e77",
    "instruction_id": "I-20261203-0001",
    "asset_id": "asset-007",
    "reduction_kw": "12.500",
    "generation": 3,
    "epoch": 12,
    "status": "acked",
    "sent_at": "2026-12-03T07:15:00.120044Z",
    "acked_at": "2026-12-03T07:15:01.903311Z"
  }
}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `schema` | string | Always `jammy.evt.v1`. |
| `site` | string | Subject site token. |
| `class` | string | `instruction`, `sequence`, or `status`. |
| `table` | string | Source table name without the `jammy.` schema. |
| `op` | string | Always `upsert` in v1. |
| `key` | object | Key columns of the row (see the tables below). |
| `src_xid` | string | xid8 of the transaction that wrote this row version, in decimal. |
| `db_epoch` | string | `system_identifier` from `pg_control_system()`, read once at relay startup. It changes when the database is recreated or replaced. It stays the same after a physical standby promotion. |
| `captured_at` | string | Time the relay read the row. It is not a business time. |
| `row` | object | Row columns (see the tables below). |

Value types:

- `numeric`: string, keeps decimal places, for example `"12.500"`.
- `bigint` and `integer`: number.
- `double precision`: number.
- `boolean`: `true` or `false`.
- `timestamptz`: RFC 3339 UTC string with microseconds, for example `"2026-12-03T07:15:02.481233Z"`.
- Nullable columns: `null`.
- `jsonb`: object as stored.
- `bytea`: base64 string in a `_b64` field.

Headers:

| Header | Value |
| --- | --- |
| `Nats-Msg-Id` | `<site>:<table>:<key>:<src_xid>`. Key columns are joined with `\|`, for example `a:commands:I-1\|asset-7:184467`. |
| `Content-Type` | `application/json` |
| `Jammy-Event-Schema` | `jammy.evt.v1` |
| `Jammy-Table` | Source table name. |

Trace context headers are added when tracing is enabled.

## Tables

### `instructions` ([fixture](testdata/evt/instructions.json))

Class `instruction`. Key: `instruction_id`.

| Field | Type | Notes |
| --- | --- | --- |
| `instruction_id` | string | |
| `body_b64` | string | Original request body, base64. |
| `body_sha256` | string | |
| `target_reduction_kw` | string (numeric) | |
| `valid_from` | timestamp | |
| `valid_until` | timestamp | |
| `status` | string | `accepted`, `dispatching`, `dispatched`, `partially_dispatched`, or `expired`. |
| `source` | string | `https` or `sqs`. |
| `received_at` | timestamp | |
| `lease_epoch` | number or null | |

### `commands` ([fixture](testdata/evt/commands.json))

Class `instruction`. Key: `instruction_id`, `asset_id`.

| Field | Type | Notes |
| --- | --- | --- |
| `command_id` | string (uuid) | |
| `instruction_id` | string | |
| `asset_id` | string | |
| `reduction_kw` | string (numeric) | |
| `generation` | number | |
| `epoch` | number | |
| `status` | string | `pending`, `acked`, `stale_epoch`, `timeout`, or `error`. |
| `sent_at` | timestamp or null | |
| `acked_at` | timestamp or null | |

### `compliance` ([fixture](testdata/evt/compliance.json))

Class `instruction`. Key: `instruction_id`, `asset_id`.

| Field | Type | Notes |
| --- | --- | --- |
| `instruction_id` | string | |
| `asset_id` | string | |
| `expected_kw` | string (numeric) | |
| `observed_reduction_kw` | string (numeric) | |
| `verdict` | string | `met`, `not_met`, or `no_data`. |
| `checked_at` | timestamp | |

### `leader_generation` ([fixture](testdata/evt/leader_generation.json))

Class `sequence`. Key: `name`.

| Field | Type | Notes |
| --- | --- | --- |
| `name` | string | |
| `generation` | number | |
| `holder` | string | |
| `acquired_at` | timestamp | |

### `site_lease_state` ([fixture](testdata/evt/site_lease_state.json))

Class `sequence`. Key: `site_id`. Each lease renewal writes a new row version, so this table produces frequent messages.

| Field | Type | Notes |
| --- | --- | --- |
| `site_id` | string | |
| `holder` | boolean | |
| `epoch` | number | |
| `fenced` | boolean | |
| `renewed_at` | timestamp | |

### `summary_1m` ([fixture](testdata/evt/summary_1m.json))

Class `status`. Key: `profile`, `routing_key`, `minute`. The processor accumulates each minute, so `count`, `sum`, `min`, and `max` grow across messages for one key.

| Field | Type | Notes |
| --- | --- | --- |
| `profile` | string | `solar`, `synth-small`, or `synth-large`. |
| `routing_key` | string | |
| `minute` | timestamp | |
| `count` | number | |
| `sum` | number | |
| `min` | number | |
| `max` | number | |

### `incidents` ([fixture](testdata/evt/incidents.json))

Class `status`. Key: `id`.

| Field | Type | Notes |
| --- | --- | --- |
| `id` | number | |
| `routing_key` | string | |
| `profile` | string | |
| `kind` | string | `drop` or `over_capacity`. |
| `window_start` | timestamp | |
| `window_end` | timestamp | |
| `details` | object | |

## Relation to control events

`evt-relay` and the dispatcher's [control events](CONTROL_EVENTS.md) outbox are separate paths. Both stay in place, and their database objects, streams and subjects do not overlap.

| | Control events | `evt-relay` |
| --- | --- | --- |
| Pattern | Transactional outbox (`jammy.control_events`, migration `0005`) | `xmin` polling (`jammy.evt_relay_cursor`, `jammy.evt_xid8`, migration `0007`) |
| Publisher | dispatcher relay while it holds the active lease | Separate service, one replica |
| Content | Transition and audit events: `instruction.received`, `instruction.allocated` (with exclusions), `command.result`, `instruction.status`, `ranking.updated` | Latest row state of seven tables, `jammy.evt.v1` |
| Stream and subject | `CONTROL_EVENTS_STREAM`, `jammy.control.<stream>.<event_type>` | `evt-instruction`, `evt-sequence`, `evt-status`, `jammy.evt.<class>.<site>` |
| Default | `CONTROL_EVENTS_ENABLED=false` | Helm `evt-relay.enabled=false` |

`evt-relay` does not carry ranking or allocation exclusions. Use control events for those.

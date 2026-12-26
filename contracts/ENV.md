# Environment variables

Set the variables required by the service and its selected mode. A dash in the default column means no default is defined. For settings read through the shared environment helper, `<NAME>_FILE` takes precedence over `<NAME>`. Variables that already name a file specify a path directly.

## Value grammar

- Names ending in `_SECONDS` take non-negative integer seconds and match `^[0-9]+$`, for example `SHUTDOWN_TIMEOUT_SECONDS=25`.
- Other durations match `^[0-9]+(s|m|h)$`, for example `120s`, `45m`, or `24h`.
- Sizes match `^[0-9]+(KiB|MiB|GiB)?$`, for example `4096`, `16MiB`, or `60GiB`. A bare number is bytes. Suffixes use powers of 1024.
- Lists use comma-separated items without spaces, for example `raw-a1,raw-a2`.
- Booleans are `true` or `false`.

An invalid value fails startup. The shared [environment fixtures](testdata/env_cases.json) express parsed durations in seconds and sizes in bytes. A fixture's `name`, when present, selects the grammar for that environment variable.

## Common

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `SITE_ID` | — | Yes | Site string for logs and metrics, such as `jammy-a`, `jammy-b`, `jammy-c`, or `jammy-obs` (`site-*` is used for event `region`). Accepted without a format check. |
| `INSTANCE_ID` | Hostname | No | Instance in metrics and logs, and `ingest_id`. |
| `HTTP_PORT` | `8080` | No | Public API port for instruction-api, operator-dashboard, ingest and plantsim. |
| `ADMIN_PORT` | `9090` | No | `/livez`, `/readyz`, and `/metrics`. |
| `LOG_LEVEL` | `info` | No | JSON logging level. |
| `SHUTDOWN_TIMEOUT_SECONDS` | `25` | No | SIGTERM drain deadline. Kubernetes termination grace period is 30 seconds. |
| `PIPELINE_MODE` | `jetstream` | No | `jetstream` or `direct-db` for ingest, processor and archiver. |
| `DATABASE_URL` / `DATABASE_URL_FILE` | — | When using PostgreSQL | PostgreSQL connection URL or file containing it. |
| `WRITE_FENCE` | `false` | No | Require a fresh local site lease from a DynamoDB-enabled dispatcher for processor, instruction-api and direct-db ingest writes. instruction-api answers `503` while fenced. |
| `DB_POOL_MIN` | `1` | No | Minimum PostgreSQL connections per container. The pool opens in the background; startup never waits for the DB (readiness reports it). |
| `DB_POOL_MAX` | `10` | No | Maximum PostgreSQL connections per instance (per pod). Go services use one pool. |
| `NATS_URL` | — | In `jetstream` mode, and for the dispatcher with control events | NATS endpoint for ingest, processor, archiver and dispatcher. |
| `NATS_CREDS_FILE` | — | When NATS requires credentials | Path to the NATS credentials file. |
| `NATS_DONT_RANDOMIZE` | `false` | No | Go services only. `true` connects to the `NATS_URL` servers in listed order instead of shuffling them. Use it only with a per-instance URL list (preferred server first); keep it `false` for shared `NATS_URL` consumers. |
| `INGEST_STREAM` | — | Ingest in `jetstream` mode | Instance-specific stream, for example `raw-a1`. |
| `NATS_STREAMS` | — | Processor and archiver in `jetstream` mode | Comma-separated list of ingest streams with no spaces, for example `raw-a1,raw-a2`. |
| `S3_BUCKET` | — | Archiver and portal-publisher | S3 bucket. |
| `S3_PREFIX` | Empty | No | Optional key prefix prepended to every object key written or read by archiver and portal-publisher. |
| `S3_ENDPOINT` | AWS endpoint | No | S3 endpoint override. |
| `S3_REGION` | `ap-northeast-2` | No | S3 region. |
| `S3_FORCE_PATH_STYLE` | `false` | No | Path-style S3 addressing. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Empty | No | OTLP gRPC endpoint (`http://` or `https://`). The `<NAME>_FILE` override (`OTEL_EXPORTER_OTLP_ENDPOINT_FILE`) also applies; no trace or log exporter is registered when the final resolved value is empty, and log export is also disabled when `OTEL_LOGS_EXPORTER=none` even with an endpoint. |
| `OTEL_TRACES_SAMPLER` | `parentbased_always_on` (SDK default) | No | OpenTelemetry Go SDK trace sampler (for example, `parentbased_traceidratio`). The TracerProvider and sampler are always initialized even when `OTEL_EXPORTER_OTLP_ENDPOINT` is empty, so the sampling flag is still propagated in `traceparent`. Read directly by the SDK: `_FILE` overrides do not apply, and an unset or invalid value falls back to `parentbased_always_on` (100% sampling for root spans) instead of failing startup. |
| `OTEL_TRACES_SAMPLER_ARG` | — | No | Argument for `OTEL_TRACES_SAMPLER` (for example, `0.1` for `parentbased_traceidratio`). Read directly by the SDK: `_FILE` overrides do not apply, and an unset or invalid value falls back to the SDK default (ratio `1.0`, 100% sampling for root spans, for `traceidratio` and `parentbased_traceidratio`) instead of failing startup. |
| `OTEL_RESOURCE_ATTRIBUTES` | Set by the chart | No | Includes `service.version` and `deployment.environment`. |
| `GOMEMLIMIT` | Unset | No | Go runtime soft memory limit. The chart sets it from `goMemLimit` for Go pipeline services (ingest `1800MiB` with a `2Gi` limit, processor and archiver `900MiB` with a `1Gi` limit). Keep it below the container memory limit. |

The shared admin server returns `application/json` on `GET /readyz`. The response is
`{"status":"ok","checks":{"postgres":"ok"}}` with HTTP 200 when all registered checks pass.
Each check has a one-second timeout and reports `"ok"` or `"fail"`. Any failed or timed-out
check sets the overall status to `"fail"` and returns HTTP 503. While draining, the server
returns HTTP 503 with `{"status":"fail","checks":{}}`.

AWS credentials use the SDK's standard provider chain. PostgreSQL is used by instruction-api, operator-dashboard, dispatcher, processor, portal-publisher, migrate, and direct-db ingest and archiver.

## instruction-api

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `HMAC_KEYS_FILE` | — | Yes | Path to a JSON object mapping key IDs to secrets. |
| `HMAC_MAX_SKEW_SECONDS` | `300` | No | Maximum timestamp skew in either direction. |
| `HMAC_KEY_ID_HEADER` | `X-Jammy-Key-Id` | No | HTTP header carrying the HMAC signing key ID. |
| `HMAC_TIMESTAMP_HEADER` | `X-Jammy-Timestamp` | No | HTTP header carrying the Unix request timestamp. |
| `HMAC_SIGNATURE_HEADER` | `X-Jammy-Signature` | No | HTTP header carrying the HMAC-SHA256 hex digest. |
| `LEASE_EPOCH_HEADER` | `X-Jammy-Lease-Epoch,X-Lease-Epoch` | No | Comma-separated lease epoch header names checked in order. |
| `INSTRUCTION_ID_FIELD` | `instruction_id,command_id` | No | Comma-separated JSON ID fields checked in order when mapping to `instruction_id`. |
| `INSTRUCTION_POST_PATHS` | `/v1/instructions,/commands` | No | Comma-separated POST intake paths registered by the API. |
| `INSTRUCTION_MAX_BODY_BYTES` | `65536` | No | Maximum request body size for instruction endpoints. |

## dispatcher

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `LEASE_MODE` | — | Yes | `dynamodb` or `disabled`. Disabled uses epoch 0. |
| `LEASE_TABLE` | — | In `dynamodb` mode | DynamoDB lease table. |
| `LEASE_KEY_NAME` | `lease_id` | No | String partition key attribute. Use `lease_name` with the legacy table. |
| `LEASE_KEY_VALUE` | `db-primary` | No | Partition key value. Use `active-site` with the legacy item. |
| `LEASE_HOLDER` | `SITE_ID` | No | Value written to and matched against the lease item's `holder` attribute. |
| `LEASE_AUTO_ACQUIRE` | — | In `dynamodb` mode | `true` permits automatic creation of a missing lease. The current holder can renew an expired lease with the same epoch. Change the holder only with the AWS operator script (`lease_ctl.py takeover` or `switch`). |
| `LEASE_TTL_SECONDS` | `15` | No | Lease expiry. |
| `LEASE_RENEW_SECONDS` | `5` | No | Target interval for conditional renewal, capped at half of `LEASE_FENCE_SECONDS`. |
| `LEASE_FENCE_SECONDS` | `10` | No | Maximum time since renewal before the dispatcher and fenced writers stop. Must be positive and less than `LEASE_TTL_SECONDS`. |
| `LEASE_LIVENESS_SECONDS` | `20` | No | Positive integer, at least `15` (or `LEASE_TTL_SECONDS` when that is shorter). In `dynamodb` mode, `/livez` returns `503` when the last lease-loop attempt began more than this many seconds ago. Standby cycles and failed attempts count. |
| `DYNAMODB_ENDPOINT` | — | No | DynamoDB endpoint override. |
| `PLANT_GATEWAY_URL` | — | Yes | Base URL for `POST /v1/commands`. |
| `COMMAND_TIMEOUT_SECONDS` | `10` | No | Command request timeout. |
| `SQS_QUEUE_URL` | Empty | No | Empty disables SQS ingestion. The lease holder long-polls 20 s for up to 10 messages and deletes, without storing, messages whose `valid_until` attribute (Unix seconds, set by the command router) has passed. Unprocessed messages are made visible again at once when the lease is lost or a message fails. |
| `SQS_ENDPOINT` | — | No | SQS endpoint override. |
| `HMAC_KEYS_FILE` | — | When `SQS_QUEUE_URL` is set | Same file and format as instruction-api. The dispatcher does not start without it when SQS is configured. Every message must carry the command router's signature attributes; see the dispatcher README. |
| `HMAC_MAX_SKEW_SECONDS` | `300` | No | Allowed future skew of the signature timestamp. A queued message may be up to 900 s (router `VALID_SEC`) plus this value old. |
| `HMAC_KEY_ID_HEADER` | `X-Jammy-Key-Id` | No | SQS message attribute carrying the signing key ID. |
| `HMAC_TIMESTAMP_HEADER` | `X-Jammy-Timestamp` | No | SQS message attribute carrying the Unix signing timestamp. |
| `HMAC_SIGNATURE_HEADER` | `X-Jammy-Signature` | No | SQS message attribute carrying the HMAC-SHA256 hex digest. |
| `DISPATCH_POLL_SECONDS` | `1` | No | Dispatch polling interval. |
| `DISPATCH_CYCLE_TIMEOUT_SECONDS` | `60` | No | Deadline for the database work of one dispatch cycle; positive. A command already sent still records its result. |
| `DISPATCH_DB_STATEMENT_TIMEOUT_SECONDS` | `15` | No | PostgreSQL `statement_timeout` for dispatcher connections; positive. |
| `DISPATCH_DB_LOCK_TIMEOUT_SECONDS` | `3` | No | PostgreSQL `lock_timeout` for dispatcher connections; positive. |
| `COMPLIANCE_GRACE_SECONDS` | `120` | No | Compliance check grace period. |
| `COMPLIANCE_TOLERANCE` | `0.05` | No | Allowed shortfall as a fraction of target reduction, greater than 0 and at most 1. |
| `ALLOCATION_STATE_MAX_AGE` | `900s` | No | Older solar readings contribute zero output to allocation (and mark plants `no_telemetry` in `ranking` mode). |
| `ALLOCATION_MODE` | `proportional` | No | `proportional` or `ranking`. `ranking` refreshes `jammy.curtailment_ranking`, waits for active dispatched windows to end, and allocates in rank order. |
| `RANKING_ABNORMAL_LOOKBACK` | `15m` | No | Lookback window (`s`, `m`, or `h`) for `over_capacity`, `drop`, and `command_failed` abnormal checks in `ranking` mode. |

The default liveness limit allows for two DynamoDB calls per renewal, each with a 2-second connect timeout, a 3-second read timeout and no SDK retries. It also leaves room for a serialized readiness read and the default 2.5-second loop delay. Size the limit for the configured renewal cadence and expected dependency latency.

## control events

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `CONTROL_EVENTS_ENABLED` | `false` | No | instruction-api and dispatcher write [control events](CONTROL_EVENTS.md) to the outbox. The dispatcher also publishes them. |
| `CONTROL_EVENTS_STREAM` | — | Dispatcher when enabled | JetStream stream name, without `>`, `*`, `.`, space, `/`, `\` or control whitespace. |
| `CONTROL_EVENTS_MAX_AGE` | `168h` | No | Dispatcher. Stream retention age; must be positive. |
| `CONTROL_EVENTS_MAX_BYTES` | `1GiB` | No | Dispatcher. Stream storage limit. |
| `CONTROL_EVENTS_REPLICAS` | `1` | No | Dispatcher. JetStream stream replication factor (`1`..`5`) when creating a missing stream. |

When enabled, the dispatcher also requires `NATS_URL` (and `NATS_CREDS_FILE` when needed) in either
`PIPELINE_MODE`, and `DB_POOL_MAX` of at least `2`. Readiness does not depend on NATS.
instruction-api does not connect to NATS.

## operator-dashboard

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `DASHBOARD_USERS_FILE` | — | Yes | Path to a JSON object mapping non-empty usernames (without `:`) to non-empty Basic auth passwords. |
| `DASHBOARD_ASSET_SITES_FILE` | Empty | No | JSON file with the same format as `PORTAL_ASSET_SITES_FILE`, for every plant. Empty hides the location map. An unreadable file or a site outside the map also hides it, with a warning. Rust image only. |
| `DASHBOARD_OPENMETADATA_ORIGIN` | Empty | No | Enables the authenticated operator settlement lineage page. Use an HTTPS origin or a loopback origin backed by an authenticated tunnel. |
| `DASHBOARD_OPENMETADATA_EMAIL` | Empty | With origin | OpenMetadata account name restricted to read-only lineage. |
| `DASHBOARD_OPENMETADATA_PASSWORD_FILE` | Empty | With origin | Path to the server-side secret file for the lineage reader. The browser receives verified seal identifiers only. |
| `DASHBOARD_HMAC_SECRET` / `DASHBOARD_HMAC_SECRET_FILE` | — | Yes | Signing secret for the fixed key ID `dashboard` when forwarding `POST /v1/instructions` to `instruction-api`. |
| `DASHBOARD_SESSION_KEY` / `DASHBOARD_SESSION_KEY_FILE` | Empty | No | Key that signs the login cookie: 32 random bytes in base64, such as `openssl rand -base64 32`. Any other format stops startup. Empty uses a random key per process, so a restart signs everyone out and several replicas do not accept each other's logins. Give every replica the same key. Rust image only. |
| `INSTRUCTION_API_URL` | — | Yes | Base HTTP(S) origin URL for `instruction-api` (no path, userinfo, or fragment). |
| `BUSINESS_PORTAL_URL` | Empty | No | HTTP(S) origin of the business portal. Adds links to that portal and its `/welcome` home. Empty hides them. Rust image only. |
| `ALLOCATION_STATE_MAX_AGE` | `900s` | No | Maximum age for fresh solar `latest_state` readings in current output queries; match the dispatcher setting. |
| `COMPLIANCE_GRACE_SECONDS` | `120` | No | Compliance grace period in seconds for computing plant detail observation buckets; match the dispatcher setting. |

## ingest

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `INGEST_MAX_BODY_BYTES` | `16MiB` | No | Wire request size limit. |
| `INGEST_MAX_DECOMPRESSED_BYTES` | `64MiB` | No | Decompressed request size limit. |
| `INGEST_MAX_INFLIGHT` | `64` | No | Inflight request limit. |
| `INGEST_INFLIGHT_BYTES` | `768MiB` | No | Ingest-go. Estimated memory budget for inflight requests: 1 MiB plus 2 × wire size plus 4 × decoded size each. A zstd frame that omits its content size counts as `INGEST_MAX_DECOMPRESSED_BYTES`. A request over the remaining budget gets `429` with `Retry-After: 1`. Startup fails if one maximum-size request does not fit. The default fits a `2Gi` limit with `GOMEMLIMIT=1800MiB`. |
| `GATE_MAX_PAST` | `24h` | No | Earliest acceptable event time. Also supplies the partition lookback. |
| `GATE_MAX_FUTURE` | `5m` | No | Latest acceptable event time. |
| `JS_MAX_AGE` | `45m` | No | Raw stream retention age. |
| `JS_MAX_BYTES` | `60GiB` | No | Raw stream storage limit. |
| `JS_RETENTION` | `limits` | No | Ingest-go in JetStream mode. Expected raw retention, `limits` or `interest`. The stream owner provisions Interest streams and both durables before ingest publishes. |
| `JS_DISCARD` | `new` | No | Ingest-go in JetStream mode. Expected raw discard policy, `new` or `old`. |
| `JS_REPLICAS` | `1` | No | Raw stream replica count, 1 to 5. Read by ingest-go. |
| `QUARANTINE_MAX_AGE` | `168h` | No | Quarantine stream retention age. |
| `QUARANTINE_MAX_BYTES` | `1GiB` | No | Quarantine stream storage limit. |
| `QUARANTINE_REPLICAS` | `JS_REPLICAS` | No | Quarantine stream replica count, 1 to 5. Read by ingest-go. |
| `INGEST_REPLAY_KEYS_FILE` | Empty | No | Ingest-go. JSON file `{"replay": "<secret>"}` that enables the replay contract. A request with any `X-Jammy-Replay-*` header must carry `X-Jammy-Replay-Key-Id: replay`, `X-Jammy-Replay-Timestamp` (Unix seconds, within 300 s), `X-Jammy-Replay-Signature` = hex HMAC-SHA256 over `ts\nmethod\npath\nsha256(body)\nreceived_at_ms`, and `X-Jammy-Replay-Received-At-Ms`. Then the gate and `Jammy-Received-At-Ms` use that original time; the request duration metric still counts from the real start. A bad or missing signature gets `401`, an invalid received time `400`. Empty: every replay request gets `401`. Requests without replay headers are unchanged. |
| `PUBLISH_RETRY_TOTAL` | `3s` | No | Ingest-go, `jetstream` mode. Total time to retry one raw-stream publish while the stream has no responder or a 1-second attempt times out (JetStream leader change). Whole number with `s`, `m` or `h`. When it runs out, ingest answers 503 with `Retry-After: 2`. |

JetStream uses file storage, no stream compression, and a 2-minute duplicate window. Quarantine uses Limits retention and discard-new. Ingest-go reports policy drift on existing streams and leaves configuration changes to the stream owner. Direct-db ingest claims `processed_batches('ingest', batch_id)` in the same transaction as its raw and quarantine writes. A conflict skips both writes. The same event ID in different batches is outside batch deduplication. Each owner deletes only its own claim rows older than one day every 10 minutes.

## replayer

`apps/replayer-go` runs as a Site B Job after Site A returns. It reads `REPLAY_STREAM` through a durable consumer and POSTs each batch, with its original `batch_id`, body and receive time, to the first `REPLAY_TARGETS` URL that answers `202`. Before every POST it reads the DynamoDB lease with ConsistentRead and stops unless `holder` is `REPLAY_LEASE_HOLDER`, the epoch equals the one seen at start, and `expires_at` is in the future; it never writes the lease. It stores a receipt in `REPLAY_RECEIPTS_BUCKET`, keyed by stream sequence, before its ACK, and reuses a stored receipt after a restart without a second POST. A duplicate answer records the accepted and rejected counts as `null` (unknown). It never deletes from the stream and refuses a stream whose retention is not `limits`. It exits 0 when nothing is pending. Metrics: `jammy_replayer_batches{result=accepted|duplicate|reused}` and `jammy_replayer_pending`.

`replayer reconcile -parquet-dir DIR [-consumer processor]` reads `NATS_URL`, `REPLAY_STREAM`, `REPLAY_RECEIPTS_BUCKET` and the Site A `DATABASE_URL`. It prints `seq, batch_id, events, verdict, reason` per message: `MISSING` (no `processed_batches` claim, or an event ID absent from the Parquet files), `UNVERIFIED` (no receipt, a duplicate receipt, fewer accepted than events, or a claim older than the replay POST, which may be an earlier partial accept) or `OK`. It exits 0 only when every batch is `OK`, 2 otherwise. Delete from raw-b only after it exits 0.

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `REPLAY_STREAM` | `raw-b` | No | Buffer stream to replay. |
| `REPLAY_CONSUMER` | `replayer` | No | Durable consumer name. |
| `REPLAY_RECEIPTS_BUCKET` | `replay-receipts` | No | JetStream key-value bucket for receipts, created with the stream's replica count. |
| `REPLAY_TARGETS` | — | Yes | Comma-separated Site A ingest base URLs, tried in order. |
| `REPLAY_KEYS_FILE` | — | Yes | The same JSON key file as `INGEST_REPLAY_KEYS_FILE`. |
| `REPLAY_RATE_PER_SECOND` | `5` | No | Maximum POST attempts per second, failover attempts included. |
| `REPLAY_LEASE_HOLDER` | — | Yes | Lease holder that must own the lease, Site A's `LEASE_HOLDER`. |
| `LEASE_TABLE` | — | Yes | DynamoDB lease table. |
| `LEASE_KEY_NAME`, `LEASE_KEY_VALUE` | `lease_id`, `db-primary` | No | Lease item key. |
| `DYNAMODB_ENDPOINT` | Empty | No | DynamoDB endpoint override. |

## processor

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `CONSUMER_NAME` | `processor` | No | Consumer and batch deduplication owner. |
| `ACK_WAIT_SECONDS` | `30` | No | JetStream acknowledgement deadline. |
| `MAX_ACK_PENDING` | `1000` | No | JetStream consumer pending limit. |
| `INGEST_MAX_DECOMPRESSED_BYTES` | `64MiB` | No | Processor-go in `jetstream` mode. Decode limit for raw messages; set the same value as ingest. |
| `PROCESSOR_MAX_DELIVER` | `10` | No | Maximum JetStream delivery attempts per message before the broker stops redelivering it. |
| `FETCH_BATCH` | `64` | No | JetStream fetch batch size. |
| `STATE_FLUSH_SECONDS` | `1` | No | Latest-state upsert interval. Crash loses in-memory per-key updates since last successful flush (failed flushes re-queue, window > `1s` possible; graceful stop `flushAtShutdown` also loses pending values on `ErrFenced` or shutdown deadline expiry, `main.go:530-547`). Redelivery skips `processed_batches` claims (1d prune on consumer `Prepare`, `store.go:43-54,92-94`); DB updates need newer `event_time` (`store.go:304-308`). Site A (`raw_events` empty, `interest` retention): stream-level 240s `/jsz` p99 `5.09s` + `1s` ≈ `6.1s` estimate (not per-key arrival; assumes very next stream message has newer `event_time` for that key than DB and next-interval flush succeeds, no proc/restart delay); 24h `summary_1m` `60.0/count` p99 `5.45s` (4 `solar` keys). Key recovery, minute-boundary error, target kW unmeasured/unknown (G1 unconfirmed; `167`/`2,051 kW` arithmetic only); same-tx (`+125%` p99 `k4/w4` `10s`×3 vs `255.3→47.19ms` `30s`×1) deferred. Dispatcher default `900s` (`apps/dispatcher/main.go:121`, though the `ALLOCATION_STATE_MAX_AGE` rows above currently list `120s`). See [processor README](../apps/processor-go/README.md#latest_state-crash-loss-and-deferral). |
| `GATE_MAX_PAST` | `24h` | No | Partition lookback. |
| `ANOMALY_DROP_RATIO` | `0.5` | No | The last minute mean triggers `drop` at or below this fraction of the five-minute mean. |

Solar output above `capacity_kw × 1.1` triggers `over_capacity`. The assets cache refreshes every 60 seconds.

## archiver

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `CONSUMER_NAME` | `archiver` | No | JetStream durable consumer. |
| `ARCHIVE_FLUSH_SECONDS` | `10` | No | Time threshold for a flush. |
| `ARCHIVE_FLUSH_BYTES` | `64MiB` | No | Size threshold for a flush, counted as received JetStream payload bytes (compressed wire bytes). |
| `ARCHIVE_ZSTD_LEVEL` | `1` | No | Parquet compression level. |
| `ARCHIVE_MAX_UPLOAD_BPS` | `0` | No | Upload bandwidth limit. Zero disables rate limiting. |
| `SEAL_LATENESS` | `10m` | No | Allowed lateness before sealing. |
| `STAGE_DIR` | `/stage` | No | Writable staging directory. |
| `ACK_WAIT_SECONDS` | `90` with defaults | No | JetStream acknowledgement deadline. When unset, defaults to three times `ARCHIVE_FLUSH_SECONDS` plus 60. |
| `S3_PRIMARY_ACCESS_KEY_ID` / `S3_PRIMARY_SECRET_ACCESS_KEY` | — | When dual write is enabled | archiver-go. Static credentials for the primary store. Set both or neither. When unset, the primary uses the SDK's standard chain. |
| `ARCHIVE_SECONDARY_ENABLED` | `false` | No | archiver-go. Also write each Parquet object to a [secondary S3 store](../apps/archiver-go/README.md#secondary-store-dual-write). The variables below are read only when `true`. |
| `S3_SECONDARY_ENDPOINT` | AWS regional endpoint | No | Secondary endpoint override. |
| `S3_SECONDARY_REGION` | — | When enabled | Secondary region, for example `ap-northeast-2`. |
| `S3_SECONDARY_BUCKET` | — | When enabled | Secondary bucket. |
| `S3_SECONDARY_PREFIX` | `S3_PREFIX` | No | Secondary key prefix. It replaces `S3_PREFIX` in each key. |
| `S3_SECONDARY_FORCE_PATH_STYLE` | `false` | No | Path-style addressing for the secondary. |
| `S3_SECONDARY_STORAGE_CLASS` | `STANDARD` | No | S3 storage class, for example `STANDARD_IA`. |
| `ARCHIVE_SECONDARY_STREAM` | `archive-secondary-<SITE_ID>` | No | Backlog JetStream stream. The subject is `archive.secondary.<SITE_ID>`, so `SITE_ID` must be one subject token. |
| `ARCHIVE_SECONDARY_MAX_BYTES` | `1GiB` | No | Backlog stream limit. A full stream rejects new entries. |
| `ARCHIVE_SECONDARY_CACHE_BYTES` | `256MiB` | No | In-memory cache of uploaded objects. Zero disables it. |
| `ARCHIVE_SECONDARY_CONCURRENCY` | `2` | No | Parallel secondary uploads per instance. |

## evt-relay

evt-relay always requires `DATABASE_URL` and `NATS_URL`. It does not read `PIPELINE_MODE`. It also uses `NATS_CREDS_FILE`, `ADMIN_PORT`, `SHUTDOWN_TIMEOUT_SECONDS`, `SITE_ID`, `LOG_LEVEL`, and `OTEL_*` from the common table. Messages are described in [EVENTS.md](EVENTS.md).

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `EVT_SUBJECT_SITE` | — | Yes | Last subject token. Matches `^[a-z0-9][a-z0-9-]*$`. |
| `EVT_RELAY_NAME` | `evt-relay` | No | Nonempty `relay` value of the cursor rows. Not used in `Nats-Msg-Id`. |
| `EVT_TABLES` | All seven tables | No | List of known table names to publish. |
| `EVT_POLL_INTERVAL` | `2s` | No | Poll interval for the `instruction` and `sequence` classes. At least `1s`. |
| `EVT_STATUS_POLL_INTERVAL` | `30s` | No | Poll interval for the `status` class. At least `1s`. |
| `EVT_BATCH_SIZE` | `500` | No | Rows read per table in one poll, from 1 to 10000. |
| `EVT_SUMMARY_LOOKBACK` | `2h` | No | `summary_1m` read range. At most `24h`. |
| `EVT_START_MODE` | `all` | No | Start point when a cursor row is missing: `all` backfills from xid `0`, `now` starts at the current frontier. |
| `EVT_CREATE_STREAMS` | `false` | No | Create a missing `evt-*` stream. An existing stream is never modified. |
| `EVT_STREAM_REPLICAS` | `3` | No | Replicas for a created stream, from 1 to 5. |
| `EVT_STREAM_MAX_AGE` | `72h` | No | `MaxAge` for a created stream. |

## portal-publisher

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `PORTAL_INTERVAL_SECONDS` | `60` | No | Publish interval. |
| `PORTAL_PREFIX` | `portal` | No | Prefix for tenant JSON views. |
| `PORTAL_LIVE_INTERVAL_SECONDS` | `0` | No | `0` disables. Otherwise the leader writes current values and the last closed minute of all tenants to `<PORTAL_PREFIX>/_live/now.json.gz` in `PORTAL_AWS_BUCKET` at this interval. Requires `PORTAL_AWS_BUCKET`. |
| `PORTAL_RELAY_ADDR` | Empty | No | Listen address, such as `0.0.0.0:8081`, for `GET /views/<tenant>/latest.json` and `GET /views/<tenant>/1m/<YYYYmmddHHMM>.json`, read from `PORTAL_AWS_BUCKET`. It has no authentication, so only portal-web may reach it. When set, readiness no longer depends on `S3_BUCKET`. Requires `PORTAL_AWS_BUCKET`. |

Minute views can include `kind` (`ess` or `datacenter`) and `soc_pct` (latest ESS observation when available). Solar-only views keep the existing shape. In the live object, solar asset tuples are `[id, kw, stale]`; ESS and datacenter tuples append `kind` as the fourth item. Datacenter consumption is displayed separately from the generation total.

## portal-web

portal-web also reads `S3_BUCKET`, `S3_ENDPOINT`, `S3_PREFIX` and `SHUTDOWN_TIMEOUT_SECONDS` from the common table.

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `PORTAL_USERS_FILE` | — | Yes | Path to the JSON portal accounts. |
| `PORTAL_SESSION_KEY` / `PORTAL_SESSION_KEY_FILE` | Empty | No | Key that signs the login cookie: 32 random bytes in base64, such as `openssl rand -base64 32`. Any other format stops startup. Empty uses a random key per process, so a restart signs everyone out and several replicas do not accept each other's logins. Give every replica the same key. Rust image only. |
| `PORTAL_PREFIX` | `portal` | No | Prefix for tenant JSON views; match portal-publisher. |
| `PORTAL_LISTEN_ADDR` | `:8080` | No | HTTP listen address. |
| `PORTAL_REPORTS_BUCKET` | — | With `PORTAL_REPORTS_PREFIX` | Bucket for confirmed reports. |
| `PORTAL_REPORTS_PREFIX` | Empty | No | Empty disables confirmed reports. |
| `PUBLIC_STATUS_URL` | Empty | No | Status receiver URL proxied at `GET /public/status` (http/https only). The route is disabled when no public status source is configured. |
| `PORTAL_LIVE_KEY` | Empty | No | Key in `S3_BUCKET` of the live object, normally `<PORTAL_PREFIX>/_live/now.json.gz`. Empty disables `GET /events`, `GET /now` and the current output panel. |
| `PORTAL_PUBLIC_STATUS_KEY` | Empty | No | Key in `S3_BUCKET` of the public status object, for example `public/status.json`. Takes precedence over `PUBLIC_STATUS_URL`. |
| `PORTAL_STATUS_PROBE_TENANT` | Empty | No | Opt-in local status source. Set to a configured synthetic tenant that receives continuous probe metering. Uses its existing latest object to publish the health of that read path and the minute coverage time only. A stored public status object or upstream URL takes precedence. |
| `PORTAL_ASSET_SITES_FILE` | Empty | No | JSON file mapping asset IDs to `name`, `lat` and `lon` inside South Korea. Empty hides the site map. An unreadable file or a site outside the map also hides it, with a warning. |
| `PORTAL_COPY_URL` | Empty | No | HTTP(S) origin of the portal-publisher relay (`PORTAL_RELAY_ADDR`). Tenant views come from it when `S3_BUCKET` fails, answers too slowly or lacks the object. Settlement reports have no copy. |
| `OPERATOR_CONSOLE_URL` | Empty | No | HTTP(S) origin of the operator console. Adds links to it, also on the public `/welcome` page. Leave it empty on an internet-facing portal so that the internal address is not published. |

## ssh-login

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `SSH_LOGIN_DASHBOARD_ADDR` | `127.0.0.1:18081` | No | Dashboard listen address; the `-dashboard-addr` flag takes precedence. |
| `SSH_LOGIN_PORTAL_ADDR` | `127.0.0.1:18082` | No | Portal listen address; the `-portal-addr` flag takes precedence. |

## plantsim

| Variable | Default | Required | Use |
| --- | --- | --- | --- |
| `PLANTSIM_DELAY_MS` | `0` | No | Simulated command response delay. |
| `PLANTSIM_FAIL_RATIO` | `0` | No | Simulated command failure ratio. |

### AWS Portal

| Variable | Service | Default / behavior |
| --- | --- | --- |
| `PORTAL_AWS_BUCKET` | portal-publisher | Unset disables AWS publication. When set, `S3_BUCKET` may be omitted for AWS-only mode. AWS keys use `PORTAL_PREFIX` and omit `S3_PREFIX`. |
| `PORTAL_AWS_REGION` | portal-publisher | `ap-northeast-2` |
| `PORTAL_AWS_PROFILE` | portal-publisher | Required with AWS publication. Configure `AWS_CONFIG_FILE` with a Roles Anywhere credential process and clear `AWS_CA_BUNDLE` in that process. |
| `PORTAL_AWS_LEASE_TABLE` | portal-publisher | `jammy-lease`. The publisher consistently reads the `db-primary` lease. |
| `PORTAL_AWS_LEASE_HOLDER` | portal-publisher | Required with AWS publication. `A` or `B`. |
| `PORTAL_USERS_FILE`, `PORTAL_ASSET_SITES_FILE` | portal-web | Local file path or `secretsmanager://<secret-name>` SecretString with the same JSON format. |

AWS publication fencing: the publisher checks the `db-primary` lease before each S3 write, and S3 writes are conditional. The first publication cycle of a new holder writes its epoch into `latest.json`, even when its minute is older than the stored one. After that write, S3 rejects a writer of an older epoch. The fencing is not complete, because the lease check and the S3 PUT are not one atomic operation. A PUT that passed the check just before the lease moved can still succeed until the new holder writes that key. This applies to `latest.json` and to a `1m/` object, and a `1m/` object written this way is never overwritten. The old writer's upload is canceled after 4 seconds. The new holder writes the key in its next publication cycle (`PORTAL_INTERVAL_SECONDS`), or later while it is down, AWS calls fail, or the tenant has no summary rows.

In dual publication each cycle writes Garage before AWS, so an AWS failure does not hold back the current minute in Garage. The AWS attempt runs in the same loop and is limited to 20 seconds, so at the shortest interval the next cycle can start a few seconds late. The publisher keeps up to 60 failed minutes in memory and retries them oldest first. A failing tenant keeps its own later minutes queued, and the other tenants continue. In AWS-only publication such a cycle counts as `error`. A restart drops them.

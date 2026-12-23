# Metrics and logs

Services expose metrics at `/metrics` on the admin port. Site, instance and service identify the emitting service. Alloy scrapes the admin endpoint and forwards to VictoriaMetrics. Experiment labels `run_id`, `arm` and `profile` are added at scrape time.

## HTTP duration

The OTel instrument `http.server.request.duration` is exposed as `http_server_request_duration_seconds`. Every `*_duration_seconds` histogram uses the same explicit boundaries in seconds: `0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10`.

It carries the OTel semantic-convention attributes, exposed as labels `http_request_method` (e.g. `POST`, `GET`), `http_route` (the route template such as `/v1/instructions/{id}`, never the raw path) and `http_response_status_code` (e.g. `202`). The instruction receipt SLO uses `http_route="/v1/instructions", http_request_method="POST"`.
Portal web and operator dashboard record the same instrument with a fixed route set: portal web uses `/`, `/healthz`, `/status`, `/history`, `/public/status`, `/reports`, `/reports/latest`, `/now` and `unmatched` and leaves out the long-lived `/events` stream, operator dashboard uses its matched route group or `unmatched`. Portal web exposes it on admin port `9090` (`ADMIN_PORT`).
The retired collector metric `http_requests_total` is not emitted; `http_server_request_duration_seconds` replaces it.

## Service metrics

Custom metric names follow `jammy_<service>_<name>`.

| Service | Metric | Metric-specific labels |
| --- | --- | --- |
| Ingest | `jammy_ingest_events_total` | `result` (`accepted`, `rejected`, `too_large` for batches above the broker max payload, `canceled` for batches whose client left before storage finished), `reason` (gate reason code, empty unless `rejected`); every series starts at 0 |
| Ingest | `jammy_ingest_bytes_total` | `kind` (`wire` or `decompressed`) |
| Ingest | `jammy_ingest_store_duration_seconds` | — |
| Ingest | `jammy_ingest_inflight_requests` | — |
| Ingest | `jammy_ingest_inflight_limit` | — |
| Ingest | `jammy_ingest_quarantine_failures_total` | `reason` (gate reason code of rejected events whose quarantine publish failed) |
| Ingest | `jammy_ingest_publish_retries_total` | `reason` (`no_responders`, `timeout`; one per retried raw publish attempt) |
| Ingest | `jammy_ingest_publish_unconfirmed_total` | — (raw publish failed after an attempt timed out, so the batch may be stored) |
| Ingest | `jammy_ingest_interest_check_errors_total` | `reason` (`timeout`, `no_responders`, `auth`, `disconnected`, `error`; non-definitive readiness lookup error) |
| Processor | `jammy_processor_batches_total` | `result` (`ok`, `duplicate`, `error`, `poison`, `fenced` for processing attempts blocked by the writer fence, `dead_letter` for messages terminated on their last delivery after a failed commit) |
| Processor | `jammy_processor_commit_duration_seconds` | — |
| Processor | `jammy_processor_consumer_pending` | — |
| Processor | `jammy_processor_lag_seconds` | — |
| Archiver | `jammy_archiver_files_total` | `result` (`ok` for files, `retry` for each message NAKed or each failed direct DB export after a transient error, `poison` for terminated messages, `dead_letter` for batches terminated after a permanent flush error); `reason` (`auth`, `bucket`, `throttle`, `server`, `io`, `unknown`; only with `result="retry"`) |
| Archiver | `jammy_archiver_seals_total` | `result` (`ok`, `conflict`, `error` per hour seal); every series starts at 0 |
| Archiver | `jammy_archiver_messages_total` | `stream_name` (messages committed in an archive batch); every series starts at 0 |
| Archiver | `jammy_archiver_rows_total` | `stream_name` (rows committed in an archive batch); every series starts at 0 |
| Archiver | `jammy_archiver_upload_bytes_total` | — |
| Archiver | `jammy_archiver_raw_bytes_total` | — (uncompressed input bytes per uploaded Parquet file: sum over its rows of `len(event_id)+len(routing_key)+len(profile)+len(ingest_id)+len(payload)+28`, not NATS message length; added with `upload_bytes_total`; `rate(raw_bytes_total)/rate(upload_bytes_total)` is the compression ratio) |
| Archiver | `jammy_archiver_upload_duration_seconds` | — |
| Archiver | `jammy_archiver_unacked_messages` | — |
| Archiver | `jammy_archiver_seal_conflicts_total` | `ingest` (ingest instance that owns the conflicting hour) |
| Archiver | `jammy_archiver_detach_lock_timeouts_total` | — (direct DB export attempts that failed with SQLSTATE `55P03` (`lock_timeout`) in any statement of the export; present only when `PIPELINE_MODE=direct-db`; the retry wait grows 2 s doubling to 60 s and resets after an attempt without `55P03`) |
| Archiver | `jammy_archiver_secondary_uploads_total` | `result` per copy attempt (`ok`, `skipped` for an equal existing object, `retry` for a network error, timeout, 408, 429 or 5xx, `failed` for another 4xx that is retried, or an error that terminates the entry); this and the metrics below are present only when `ARCHIVE_SECONDARY_ENABLED=true` |
| Archiver | `jammy_archiver_secondary_cache_hits_total` | — |
| Archiver | `jammy_archiver_secondary_upload_seconds` | — (buckets `0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60`) |
| Archiver | `jammy_archiver_secondary_backlog_messages` | `stream_name` |
| Archiver | `jammy_archiver_secondary_backlog_bytes` | `stream_name` |
| Archiver | `jammy_archiver_secondary_oldest_age_seconds` | `stream_name` |
| Instruction API | `jammy_instruction_requests_total` | `result` (`accepted`, `existing`, `conflict`, `unauthorized`, `invalid`, `not_found`, `error`, `fenced` for writes rejected by the write fence, answered 503); every series starts at 0 |
| Dispatcher | `jammy_dispatcher_is_leader` | — |
| Dispatcher | `jammy_dispatcher_lease_active` | — |
| Dispatcher | `jammy_dispatcher_commands_total` | `result` (`acked`, `stale_epoch`, `timeout`, `error`), `reason` (`4xx`, `5xx`, `transport`; absent when `result="acked"`) |
| Dispatcher | `jammy_dispatcher_cycle_errors_total` | `stage` (`acquire`, `dispatch`, `expire`, `pending`, `ranking`, `compliance`; one per failed cycle) |
| Dispatcher | `jammy_dispatcher_leader_transitions_total` | `kind` (`acquired`, `lost`, `lease_acquired`, `lease_lost`, `lease_fenced`) |
| Dispatcher | `jammy_dispatcher_compliance_total` | `result` (`met`, `not_met`, `no_data`); every series starts at 0 |
| Dispatcher | `jammy_dispatcher_dispatch_duration_seconds` | — |
| Dispatcher | `jammy_dispatcher_pending_instructions` | — (due and unexpired accepted or dispatching instructions on the active leader) |
| Dispatcher | `jammy_dispatcher_oldest_pending_seconds` | — (age since receipt of the oldest eligible instruction, 0 when empty) |
| Dispatcher | `jammy_dispatcher_sqs_total` | `result` (`inserted`, `duplicate`, `expired`, `conflict`, `invalid`, `error`); every series starts at 0 when `SQS_QUEUE_URL` is set. `invalid` includes messages whose router signature fails |
| Dispatcher | `jammy_dispatcher_control_events_total` | `result` (`published` for events, `error` for failed relay cycles); present when control events are enabled |
| Dispatcher | `jammy_dispatcher_control_events_backlog` | — (unpublished outbox rows at the last relay cycle) |
| Portal publisher | `jammy_portal_publish_total` | `result` (`ok`, `skipped`, `error`); every series starts at 0 |
| Portal publisher | `jammy_portal_publish_last_minute_seconds` | — (gauge, Unix time of the last published minute, updated only on `ok`; absent before the first publish) |
| Portal publisher | `jammy_portal_aws_publish_total` | `result` (`ok`, `skipped`, `error`); one per AWS upload attempt |
| Shared libs | `jammy_nats_connection_events_total` | `kind` (`disconnect`, `reconnect`, `closed`, `error`); every series starts at 0 |
| Shared libs | `go_*`, `process_*` | — (standard Prometheus Go and process collectors on every service; `process_*` on Linux only) |
| Plantsim | `jammy_plantsim_commands_total` | `result` (`acked`, `stale_epoch`, `error`) |

Application label allowlist is `service`, `instance`, `site`, `result`, `reason`, `kind`, `profile`, `stage`, `stream_name`, `ingest`, and on the HTTP histogram only `http_request_method`, `http_route`, `http_response_status_code`. `result` values are the closed sets above; a value outside its set is a bug. For RED dashboards, errors are `http_response_status_code` >= 500 plus `result="error"`. Use `event_id`, `instruction_id`, `asset_id` and `batch_id` only as trace attributes or log fields.

## Logs

Emit one JSON object per line with `ts`, `level`, `msg`, `service`, `instance`, `site`, `trace_id`, and `span_id`. Keep raw payloads and secrets out of logs.

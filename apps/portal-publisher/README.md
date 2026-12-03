# Portal publisher

The portal publisher joins the last closed UTC minute in `jammy.summary_1m` to
`jammy.assets` and writes per-tenant JSON to S3. Each publication has two phases.
The first phase writes every tenant's `1m/{YYYYMMDDHHMM}.json` object. The second
phase writes every tenant's `latest.json`. Each phase runs up to 8 uploads at once.
If the first phase fails, no `latest.json` changes. A failed publication is retried
for the same minute, and a retry overwrites the same keys.

Object keys are `{S3_PREFIX}/{PORTAL_PREFIX}/{tenant}/1m/{YYYYMMDDHHMM}.json` and
`{S3_PREFIX}/{PORTAL_PREFIX}/{tenant}/latest.json`. Empty prefixes are left out.

Set `SITE_ID`, `DATABASE_URL`, and `S3_BUCKET`. The common S3 settings are in `contracts/ENV.md`.
`PORTAL_PREFIX` defaults to `portal`, and `PORTAL_INTERVAL_SECONDS` defaults to `60` (minimum `20`).
Each tick runs 10 s after the interval boundary, so minute M is published at M+1:10.
The admin endpoints `/livez`, `/readyz` (checks `postgres` and `s3`), and `/metrics`
are on port 9090 by default. The service counts publications in
`jammy_portal_publish_total` with `result` set to `ok`, `skipped`, or `error`.

Each S3 upload has a 5 second timeout. On SIGTERM, `/readyz` returns 503 at once, no
new publication starts, and a publication in progress runs for at most
`SHUTDOWN_TIMEOUT_SECONDS` minus one second.

Run `go run ./apps/portal-publisher` from the repository root.

Run `go test -race ./apps/portal-publisher/...`. `TestLoadQueryOrdersByTenantAsset`
starts `postgres:17.12-trixie` with `docker`. The other tests use fakes for the
database and S3.

## Differences from the Python service

The JSON values are the same, but the bytes differ. Python `json.dumps` writes
`", "` and `": "` separators and float forms such as `12.0`. Go writes no spaces
and `12`. Portal consumers parse JSON, so this does not affect them.

The Python service uploaded one object at a time, so a failure could leave some
`latest.json` objects on the new minute and others on the old one. The Go service
uploads in two phases, as described above.

## Python test to Go test

| Python test | Go test |
| --- | --- |
| `test_portal_rejects_invalid_env` | `TestRejectsInvalidEnv` |
| `test_portal_retries_errors_after_one_second` | `TestRetriesErrorsAfterOneSecond` |
| `test_portal_schedule_aligns_to_minute_boundaries_without_skipping` | `TestScheduleAlignsToMinuteBoundariesWithoutSkipping` |
| `test_publishes_per_tenant` | `TestPublishesPerTenant`, `TestLoadQueryOrdersByTenantAsset` |
| `test_republish_same_minute_overwrites` | `TestRepublishSameMinuteOverwrites` |
| `test_no_data_skips` | `TestNoDataSkips`, `TestLoadQueryOrdersByTenantAsset` |
| `test_s3_failure_counts_error_and_retries` | `TestS3FailureCountsErrorAndRetries` |
| `test_publishes_with_s3_prefix` | `TestPublishesWithS3Prefix`, `TestLoadDefaultsAndPrefix` |
| `test_s3_ready_bounds_stalled_bucket_check` | `TestS3ReadyBoundsStalledBucketCheck` |
| `test_s3_upload_timeout_counts_error_and_retries` | `TestS3UploadTimeoutCountsErrorAndRetries` |
| (new) | `TestS3ClientUsesAWSCABundle`, `TestLatestNotUpdatedWhenMinuteObjectFails`, `TestNoGoroutineLeakAfterTimeout`, `TestShutdownFinishesInflightUpload`, `TestShutdownDrainDeadlineBoundsStalledUpload`, `TestDatabaseFailureCountsErrorAndRetries`, `TestNextTickDelay`, `TestIsoformatMatchesPython`, `TestEncodingKeepsNonASCIIAndHasNoTrailingNewline` |

# Go archiver

Set `SITE_ID`, `S3_BUCKET`, and the standard AWS credentials. Mount a writable
volume at `STAGE_DIR` (default `/stage`). See [ENV.md](../../contracts/ENV.md) for
the full configuration and [BATCH_HANDOFF.md](../../contracts/BATCH_HANDOFF.md)
for the Parquet schema, manifest format, and object keys.

JetStream mode requires `NATS_URL` and `NATS_STREAMS`. Each stream has its own
durable pull loop. The loop flushes at the configured byte or time threshold
and ACKs the messages after writing the Parquet files and manifests to S3.
Each message keeps its sequence-based keys across retries and restarts.
A flush that fails with a transient error (network, timeout, HTTP 5xx, 408, 429, throttling, 401, 403, 404 NoSuchBucket, HTTP 400 RequestTimeout or RequestTimeoutException, HTTP 400 ExpiredToken or ExpiredTokenException, or another unclassified error without an HTTP status) is retried three times in process, then NAKed with a delay (5 s doubling up to 60 s) and redelivered without limit. A permanent error (invalid or unencodable Parquet, HTTP 400 other than RequestTimeout, RequestTimeoutException, ExpiredToken, or ExpiredTokenException, or another HTTP 4xx except 401, 403, 404 NoSuchBucket, 408, 429, and throttling error codes) terminates the batch and counts it as dead_letter. Messages that cannot be decoded are terminated as poison. Retry failures are counted by `jammy_archiver_files_total{result="retry",reason=...}`.

In `PIPELINE_MODE=direct-db`, set `DATABASE_URL` or `DATABASE_URL_FILE` and
apply both migrations. The exporter waits for the processor cursor to cover a
closed partition before it writes and verifies the S3 files. It records the
partition manifest, detaches the partition, and drops it in one database
transaction. Rows for hours that were already sealed go to `raw-late/`.

An ingest that stops, such as a replaced pod, no longer advances its own
watermark. The archiver seals its remaining hours (`Stale owner hour sealed`)
once the stream it wrote to has been archived `SEAL_LATENESS` plus one minute
past the owner's last data and past the end of the hour. The check runs every
two minutes while batches arrive, so an idle stream seals nothing until traffic
resumes. Data from a sealed owner that arrives later goes to `raw-late/`.

## Secondary store (dual write)

`ARCHIVE_SECONDARY_ENABLED=true` copies each Parquet data object to a second S3
store, such as AWS S3, without compressing it again. Manifests and seal files are
not copied. Objects archived while the setting was off are not backfilled. See
[ENV.md](../../contracts/ENV.md#archiver) for the settings.

After the primary upload is verified, and before the manifest is written and the
raw messages are ACKed, the archiver publishes `{key, size, sha256,
primary_etag}` to the backlog stream (file storage, 3 replicas or 1 on a single
server, Limits retention, discard-new). A failed publish, including a full
stream, fails the flush, so primary archiving waits until the stream accepts
entries. A secondary outage only grows the backlog until it is full.

Replicas share the durable consumer `archive-secondary`. It uploads from the
in-memory cache, or reads the object from the primary and checks its SHA-256.
Uploads use `If-None-Match: *`; an existing equal object counts as `skipped`.
A failed copy is NAKed with the archive backoff and retried without limit. Network
errors, timeouts, HTTP 408, 429 and 5xx count as `retry`. Every other HTTP 4xx,
including unknown codes, responses without a code and failed STS credential
refreshes, counts as `failed`, so that it alerts, and is also retried. Fix the
credentials or the configuration and the backlog drains.

Only these errors terminate the entry (`failed`): a size or checksum mismatch, an
invalid entry, and the codes `BadDigest`, `InvalidDigest`, `EntityTooLarge` and
`KeyTooLongError`. That object is then missing from the secondary until it is
copied by hand (the log has its key). An object that was deleted from the primary
before it was copied is retried until its backlog entry is removed by hand.

Credentials: the primary uses `S3_PRIMARY_ACCESS_KEY_ID` and
`S3_PRIMARY_SECRET_ACCESS_KEY`; the secondary uses the AWS SDK default chain
(`AWS_*`, web identity, or `credential_process`). `AWS_CA_BUNDLE` applies to the
primary only: secondary S3 and web identity STS requests use the system roots.
`direct-db` mode also needs `NATS_URL`. The cache counts against `GOMEMLIMIT`.

## Operation

The admin port serves `/livez`, `/readyz`, and `/metrics`. Run the integration
tests with Docker running using `go test -race ./apps/archiver-go/...`.

# Go ingest

Send a protobuf or ProtoJSON EventBatch to `POST /v1/batches`. Both formats accept
one zstd frame via `Content-Encoding: zstd`. The receipt reports accepted and
quarantined counts, rejection reasons, and the batch replay flag.

Quarantine with `PIPELINE_MODE=jetstream`: a batch with no accepted events returns
202 only after every rejected event is acknowledged by the quarantine stream;
otherwise it returns 503. A retry with the same `batch_id` and the same event order
stores the missing events without duplicates, within the dedup window of the current
stream (2 minutes by default; an existing stream keeps its configured value). A
single rejected event larger than the broker payload limit returns 413. For a batch
with accepted events the response is 202 based on the raw acknowledgement, and a
quarantine failure shows in `jammy_ingest_quarantine_failures` and in a
`Quarantine publish failed` WARN log.

Quarantine with `PIPELINE_MODE=direct-db`: the PostgreSQL commit decides the
response. The quarantine write shares the batch transaction, so a failure returns
503. No quarantine stream acknowledgement and no NATS payload limit apply.

Set `SITE_ID` and choose a `PIPELINE_MODE`. For `jetstream`, set `NATS_URL` and
`INGEST_STREAM`. For `direct-db`, set `DATABASE_URL` or `DATABASE_URL_FILE` and
apply the migrations before serving traffic. See [ENV.md](../../contracts/ENV.md)
for limits, connection options, and defaults. The public port defaults to 8080.
The admin port defaults to 9090 and serves `/livez`, `/readyz`, and `/metrics`.

From the repository root, run `go test -race ./apps/ingest-go/...` with Docker
running. Integration tests start the pinned NATS and PostgreSQL images on
temporary loopback ports.

# JAMMY local stack

Run commands from the repository root with Go, Docker Compose v2, curl and jq. Service names and host ports are listed in [SERVICES.md](SERVICES.md). Published ports bind to localhost. PostgreSQL, JetStream and SeaweedFS retain data in Compose volumes. ElasticMQ starts with empty state after a restart and the Make targets recreate its resources; DynamoDB Local retains state in its named volume.

```sh
make up-mvp
deploy/compose/smoke.sh mvp

make up-split
deploy/compose/smoke.sh split

make down
```

`up-mvp` starts the single PostgreSQL primary and AWS emulators. `up-split` also starts the synchronous standby and JetStream. Both wait for the database, build and run the one-shot migrate image, and initialize the `jammy-local` bucket, `jammy-instructions` queue and `jammy-site-lease` table. The Go AWS helper initializes and checks resources through the Compose-published localhost ports. `make down` stops the stack and keeps its volumes.

## Application images

Once images are available, add `APPS=1` to the Make target and select the image implementation and tag.

```sh
make up-split APPS=1 IMPL=go TAG=0.1.0-abcdef0
```

Replace the example tag with an actual image tag. `IMPL` accepts `go` or `py` and selects ingest, processor and archiver together. Without `TAG`, Make derives it from the most recent version tag or `0.1.0`, followed by the current short commit SHA. Use `make down` before switching modes with applications running. The Make targets set the pipeline, lease and PostgreSQL synchronization settings for each mode.

Copy [.env.example](.env.example) to `deploy/compose/.env` to override local settings. The example instruction API key ID is `key-a` and its local fixture secret is `fixture-secret`. Admin endpoints use port 9090 on the Compose network.

## End-to-end tests

Run `make e2e ARM=split` or `make e2e ARM=mvp` against the corresponding local profile started with `APPS=1`. Use `GO_TEST_ARGS=-run=TestGateCasesOverHTTP` to select a test and `E2E_CONTROL_ONLY=1` to run the control-plane cases against a stack without the data plane. The suite restarts Compose containers, changes JetStream limits and writes test data to the local stack.

## Seed assets

Apply a local SQL file to the migrated DB. The default input is `seed.sql` in the repository root. Use `SEED_SQL` for another path.

```sh
make seed SEED_SQL=/path/to/assets.sql
```

Use SQL that inserts into `jammy.assets`. Task 14 supplies the `payloadgen assets` command that generates this SQL.

# Task 7 Part R Step 1 — stack check

- Date: 2026-12-05
- Base commit: `0078dd3` (`origin/ha-dr/integration`)
- Code patch: none; the stack-check stop condition was reached before writing tests.
- Raw log: [raw/r-step-1.log](raw/r-step-1.log)
- Commit hash: `0078dd3` was the code head during this check; this step is recorded in an evidence-only commit.

## Commands and result

The requested toolchain PATH was exported before starting the stack. Commands run:

```sh
make up-split APPS=1
# exit status captured by wrapper: 2

docker compose --project-directory deploy/compose --profile split ps

docker compose --project-directory deploy/compose --profile split logs dispatcher-1 dispatcher-2
```

`make up-split APPS=1` failed after 90 seconds with:

```text
Services unready after 90s: dispatcher-1, dispatcher-2, portal-publisher
```

The two dispatchers emitted 164 `Lease renewal failed` warnings. The complete emitted warning event includes these fields; no `error` message field is logged, so the underlying SDK error text is not available from the requested command:

```text
dispatcher-2-1 | {"ts":"2026-12-05T01:13:36.139459055Z","level":"WARN","msg":"Lease renewal failed","service":"dispatcher","instance":"dispatcher-2","site":"jammy-a","trace_id":"","span_id":"","error_type":"*smithy.OperationError"}
dispatcher-1-1 | {"ts":"2026-12-05T01:13:37.374857916Z","level":"WARN","msg":"Lease renewal failed","service":"dispatcher","instance":"dispatcher-1","site":"jammy-a","trace_id":"","span_id":"","error_type":"*smithy.OperationError"}
```

The additional `portal-publisher` unready result differs from the known failure in the plan, which names only the two dispatchers. The dispatcher failure matches the stop condition, so no e2e tests were written or run and no dispatcher code was changed. The full dispatcher log output and complete `docker compose ps` output are retained in the raw log.

## `docker compose ps` output

```text
NAME                             IMAGE                                                                   COMMAND                  SERVICE            CREATED              STATUS                   PORTS
jammy-local-archiver-1           ghcr.io/cloud4-final/jammy-application/archiver-go:0.1.0-0078dd3        "/archiver"              archiver           About a minute ago   Up About a minute        127.0.0.1:19097->9090/tcp
jammy-local-dispatcher-1-1       ghcr.io/cloud4-final/jammy-application/dispatcher:0.1.0-0078dd3         "/dispatcher"            dispatcher-1       About a minute ago   Up About a minute        127.0.0.1:19094->9090/tcp
jammy-local-dispatcher-2-1       ghcr.io/cloud4-final/jammy-application/dispatcher:0.1.0-0078dd3         "/dispatcher"            dispatcher-2       About a minute ago   Up About a minute        127.0.0.1:19095->9090/tcp
jammy-local-dynamodb-local-1     amazon/dynamodb-local:3.3.2                                             "java -jar DynamoDBL…"   dynamodb-local     2 minutes ago        Up 2 minutes             127.0.0.1:8000->8000/tcp
jammy-local-elasticmq-1          softwaremill/elasticmq-native:1.7.1                                     "/sbin/tini -- /opt/…"   elasticmq          2 minutes ago        Up 2 minutes             127.0.0.1:9324->9324/tcp
jammy-local-ingest-a1-1          ghcr.io/cloud4-final/jammy-application/ingest-go:0.1.0-0078dd3          "/ingest"               ingest-a1           About a minute ago   Up About a minute        127.0.0.1:18081->8080/tcp, 127.0.0.1:19091->9090/tcp
jammy-local-ingest-a2-1          ghcr.io/cloud4-final/jammy-application/ingest-go:0.1.0-0078dd3          "/ingest"               ingest-a2           About a minute ago   Up About a minute        127.0.0.1:18082->8080/tcp, 127.0.0.1:19092->9090/tcp
jammy-local-instruction-api-1    ghcr.io/cloud4-final/jammy-application/instruction-api:0.1.0-0078dd3    "/instruction-api"      instruction-api    About a minute ago   Up About a minute        127.0.0.1:18080->8080/tcp, 127.0.0.1:19093->9090/tcp
jammy-local-nats-1               nats:2.15.3                                                             "/nats-server -c /et…"   nats               2 minutes ago        Up 2 minutes             127.0.0.1:4222->4222/tcp, 127.0.0.1:8222->8222/tcp
jammy-local-pg-primary-1         postgres:17.12-trixie                                                   "docker-entrypoint.s…"   pg-primary         2 minutes ago        Up 2 minutes (healthy)   127.0.0.1:5432->5432/tcp
jammy-local-pg-standby-1         postgres:17.12-trixie                                                   "/usr/local/bin/stan…"   pg-standby         2 minutes ago        Up 2 minutes (healthy)   127.0.0.1:5433->5432/tcp
jammy-local-plantsim-1           ghcr.io/cloud4-final/jammy-application/plantsim:0.1.0-0078dd3           "/plantsim"             plantsim           About a minute ago   Up About a minute        127.0.0.1:18090->8080/tcp, 127.0.0.1:19099->9090/tcp
jammy-local-portal-publisher-1   ghcr.io/cloud4-final/jammy-application/portal-publisher:0.1.0-0078dd3   "/portal-publisher"    portal-publisher   About a minute ago   Up About a minute        127.0.0.1:19098->9090/tcp
jammy-local-processor-1          ghcr.io/cloud4-final/jammy-application/processor-go:0.1.0-0078dd3       "/processor"            processor          About a minute ago   Up About a minute        127.0.0.1:19096->9090/tcp
jammy-local-seaweedfs-1          chrislusf/seaweedfs:4.54                                                "/entrypoint.sh mini…"   seaweedfs          2 minutes ago        Up 2 minutes             127.0.0.1:8333->8333/tcp
```

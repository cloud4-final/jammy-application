# JAMMY platform Helm chart

Use the tool versions in [VERSIONS.md](../../../docs/backend/VERSIONS.md). The chart installs into the existing `jammy` namespace by default. Run Helm with `--namespace jammy` so the release and its resources use the same namespace.

| Values | Data path | Required node labels |
| --- | --- | --- |
| `values-mvp.yaml` | Direct PostgreSQL, one replica per enabled service | `role=main` |
| `values-split.yaml` | JetStream, two ingest instances and two dispatchers | Two `role=control` nodes. Ingest nodes use `role=ingest` and `jammy.io/ingest-instance=a1` or `a2`. |

Split control workloads tolerate `role=control:NoSchedule`. In the split profile the operator dashboard runs two replicas on the `role=ingest` nodes (A1 and A2) with `spread: true`, and `evt-relay` runs on a control node when enabled. Dispatcher replicas require distinct hostnames. The ingest instances create and use `raw-a1` and `raw-a2`; processor and archiver subscribe to both. Keep one replica per ingest instance for per-instance stream ownership. The profiles set `global.siteId: jammy-a`. Supply a different site ID in the overlay when deploying another site.

## Site values and secrets

Provide an overlay outside version control, for example `/path/to/site-values.yaml`.

| Value | Input |
| --- | --- |
| `global.image.tag` | Published release tag or `<version>-<sha7>`. |
| `global.existingSecret` | Name of the platform Secret in `jammy`. |
| `global.s3.bucket`, `global.s3.prefix`, `global.s3.endpoint` | Bucket, optional key prefix (`S3_PREFIX`), and optional endpoint for archiver and portal-publisher. Leave the endpoint empty to use the AWS default endpoint for the configured region. Set `region` and `forcePathStyle` as needed. Set `global.s3.existingSecret` to read S3 AWS keys from a dedicated Secret (separate from `global.existingSecret`), and `global.s3.caConfigMap` (key `caConfigMapKey`, default `ca.crt`) to mount a custom CA bundle (`AWS_CA_BUNDLE`) on S3 clients only. |
| `global.archive.store` | `garage` (default) or `aws`, archiver only. `garage` uses `global.s3.endpoint`, `region`, `forcePathStyle` and `caConfigMap`. `aws` drops `S3_ENDPOINT` and the CA bundle and sets `S3_REGION=ap-northeast-2`, `S3_FORCE_PATH_STYLE=false`. Bucket, prefix and credentials stay in `global.s3`. portal-publisher always uses `global.s3`. |
| `global.nats.url`, `global.nats.urlSecretKey` | NATS endpoint for JetStream mode, control events, and `evt-relay` in any pipeline mode. Set `global.nats.urlSecretKey` to read `NATS_URL` from a key in `global.existingSecret` instead of plain Helm values (per-instance `ingest.instances[].natsUrlSecretKey` overrides it). Set `global.nats.existingSecret` with key `NATS_CREDS` when credentials are required. |
| `global.controlEvents.enabled` | Defaults to `false`. Publishes [control events](../../../contracts/CONTROL_EVENTS.md) and requires `global.nats.url` or `global.nats.urlSecretKey` in either pipeline mode. Optional `stream` (default `control-<global.siteId>`), `maxAge` and `maxBytes`. |
| `dispatcher.env.PLANT_GATEWAY_URL` | Plant gateway base URL. Enable `plantsim` and point the gateway URL at its Service for a simulator deployment. |
| `dispatcher.env.LEASE_MODE` | Choose `disabled` or `dynamodb`. DynamoDB mode also requires `LEASE_TABLE` and `LEASE_AUTO_ACQUIRE`. |
| `dispatcher.env.ALLOCATION_MODE` | Defaults to `proportional`. Set `ranking` to compute the curtailment ranking and allocate in rank order. |
| `operator-dashboard.enabled` | Defaults to `false`. Enable it with `instruction-api.enabled: true`. |
| `evt-relay.enabled` | Defaults to `false`. Publishes main-database changes to the `evt-*` JetStream streams and requires the `0007_evt_relay_cursor` migration. `evt-relay.replicas` must be 1 and the Deployment uses `Recreate`. It has no Service or PDB. `evt-relay.env` sets `DB_POOL_MAX` (`2`), `EVT_SUBJECT_SITE` (`a`), and `EVT_CREATE_STREAMS` (`false`). |
| `global.otlpEndpoint` | Optional OTLP exporter endpoint. |
| `global.monitoringNamespace` | Namespace where Alloy runs. Defaults to `monitoring`. |

Create the namespace and prepare the Secret before installation. The Secret uses `DATABASE_URL` for database users, `HMAC_KEYS` for the instruction API key map, and `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` when supplying AWS credentials through the chart. AWS keys may be omitted when the SDK obtains credentials through another provider. Prepare the `ghcr-pull` dockerconfigjson Secret in the same namespace for private image pulls.

The chart supplies the mode, stream names, probe ports, and standard Secret references. Use each service's `env` map for settings in [ENV.md](../../../contracts/ENV.md), and its `resources` map to size each workload for the site. Default Services are ClusterIP. To expose `instruction-api` or an ingest instance externally, set its `service.type` to `NodePort` and optionally set `service.nodePort`. Admin probes and Alloy scrapes use pod port 9090. The ingress NetworkPolicy allows API port 8080 and allows pods in `global.monitoringNamespace` to reach admin port 9090.

## Shutdown

Services with an HTTP port (ingest, instruction-api, operator-dashboard, plantsim) sleep 5 seconds in a `preStop` hook so endpoints drain before `SIGTERM`, and use a 35-second termination grace period. Other services keep 30 seconds. `ingest`, per-stream `archiver` instances and `evt-relay` use the `Recreate` strategy. `portal-publisher` and `plantsim` share a Kubernetes Lease per service and roll with `maxSurge: 1` and `maxUnavailable: 0`. When `instruction-api.replicas` is greater than 1, it rolls with `maxSurge: 1` and `maxUnavailable: 0`, and prefers distinct hostnames unless `spread: true` is set.

## Stream replicas and memory

Set JetStream stream settings through `ingest.jetstream`, not `ingest.env`. The chart renders `JS_REPLICAS` for JetStream ingest and renders `QUARANTINE_REPLICAS`, `QUARANTINE_MAX_AGE` and `QUARANTINE_MAX_BYTES` only when the matching `ingest.jetstream.quarantine` value is set. The chart default is one replica; `values-split.yaml` sets three. Enable R3 in other site overlays:

```yaml
ingest:
  jetstream: {replicas: 3, quarantine: {maxBytes: 1GiB}}
  env: {JS_MAX_BYTES: 7GiB}
```

`values-split.yaml` reads each ingest instance's `NATS_URL` from `NATS_URL_A1` or `NATS_URL_A2` in `global.existingSecret` and sets `NATS_DONT_RANDOMIZE: "true"` on ingest only. List the instance's preferred NATS server first and the peers after it for failover. Processor, archiver, dispatcher and `evt-relay` keep the shared `NATS_URL` with random server order.

Each R3 stream is stored on every NATS server. With two ingest instances, keep `2×JS_MAX_BYTES + 2×QUARANTINE_MAX_BYTES` well below the per-server `max_storage`. Otherwise stream creation fails and ingest stays not ready.

Go pipeline services set `GOMEMLIMIT` from `goMemLimit` (ingest `1800MiB` with a `2Gi` limit, processor and archiver `900MiB` with a `1Gi` limit). Keep it below the container memory limit when resizing.

### Site A raw Interest retention

Site A expects `raw-a1` and `raw-a2` to use Interest retention with discard-old, 6 GiB and 6 hours per stream. The chart passes these settings to ingest-go and the stream owner applies them in JetStream. Ingest reports mismatches on existing streams and requires the owner to provision a missing Interest stream.

Before switching retention or recreating either stream, pause publishing and verify both `archiver` and `processor` durable pull consumers on that stream. For a new stream, the owner must provision it, then provision both durables before allowing ingest to publish. Use `nats stream info <stream> --json` to verify the stream configuration and `nats consumer info <stream> <durable> --json` for each durable. Use explicit ACK and the matching raw subject (`jammy.raw.raw-a1` or `jammy.raw.raw-a2`). When switching an existing stream, verify the durable ACK positions and pending backlog before and after the switch, and keep a verified recovery point.

With Interest, JetStream can acknowledge a publish even when no durable matches the subject and the message is immediately discarded. A matching message is eligible for removal after all interested consumers acknowledge it. The 6 GiB discard-old and 6-hour limits can also remove unacknowledged records. Keep both durables across consumer restarts. Ingest checks both at startup and during readiness checks, so its NATS credentials must be allowed to query consumer info. The checks are periodic. Pause producer traffic before deleting or recreating any stream or durable.

## Per-stream archiver instances

By default (`archiver.instances: []`), the chart runs a single `archiver` Deployment subscribed to all `ingest.instances` streams. In `jetstream` mode, set `archiver.instances` (each entry with `name`, `stream`, and optional `nodeSelector` merged over `archiver.nodeSelector`) to run one `archiver-<name>` Deployment (`strategy: Recreate`), Service, and PDB per stream. Every `ingest.instances` stream must be covered exactly once.

## Operator dashboard

Before enabling the dashboard, add these keys to the Secret named by `global.existingSecret`.

| Secret key | Value |
| --- | --- |
| `DASHBOARD_USERS` | JSON object mapping Basic auth usernames to passwords. |
| `DASHBOARD_HMAC_SECRET` | Dedicated signing secret for the dashboard. |
| `HMAC_KEYS` | Existing instruction API key map. Preserve its entries and add `"dashboard"` with the same value as `DASHBOARD_HMAC_SECRET`. |

The dashboard receives the two dashboard keys as read-only files. The instruction API reads the key map at startup, so restart its Deployment after changing the key map on an existing installation.

Use the ClusterIP Service with a local port-forward. The example uses release `jammy-platform` in namespace `jammy-exp`.

```sh
kubectl -n jammy-exp port-forward svc/jammy-platform-operator-dashboard 8080:8080
```

Open `http://127.0.0.1:8080` and sign in with an account from `DASHBOARD_USERS`. The ranking view is populated by a dispatcher running in `ranking` mode. When plantsim leaves telemetry unchanged after a command, treat the displayed observed reduction as fixture data.

## Install or render

From the repository root:

```sh
helm upgrade --install jammy-platform deploy/helm/jammy-platform --namespace jammy \
  -f deploy/helm/jammy-platform/values-split.yaml -f /path/to/site-values.yaml --wait=watcher
kubectl -n jammy get deployments,pods,services
```

Helm runs the migration Job before install and upgrade. Allow the Job to complete before starting the app deployments when using Kustomize. Render the Job and workloads separately:

```sh
helm template jammy-platform deploy/helm/jammy-platform --namespace jammy \
  -f deploy/helm/jammy-platform/values-split.yaml -f /path/to/site-values.yaml \
  --show-only templates/job-migrate.yaml > /tmp/jammy-migrate.yaml
make helm-render ARM=split HELM_VALUES=/path/to/site-values.yaml
kubectl kustomize deploy/helm/rendered/split
```

Run the rendered Job and wait for completion before applying the rendered Kustomization. The Kustomization contains the long-running resources; the Job is a separate operation. Set `migrate.enabled: false` when the schema is already managed separately. Use the same arm and site settings for the migration and app renders.

## Verification

`make helm-test` runs the unit tests, lints both profiles, and validates the full rendered resources against Kubernetes 1.37.2 schemas. For a local cluster smoke, make the T3 Compose stack and the selected images available in Docker, then run `IMPL=go TAG=<published-tag> deploy/helm/k3d-smoke.sh`. It starts isolated Compose dependencies and k3d clusters, installs both profiles and waits for all app pods to become Ready. The smoke uses fixture credentials and deletes its own clusters and Compose volumes on exit.

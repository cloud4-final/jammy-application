# Jammy monitoring chart

This independent Helm release moves the in-cluster metrics stack into the
`monitoring` namespace. It owns VictoriaMetrics, two vmagent collectors, the
exporters, kube-state-metrics, Alloy log collection, scrape RBAC, the additive
admin scrape NetworkPolicy in `jammy`, Services, and their ConfigMaps.

## Cutover defaults

- `relays.enabled: false` keeps the first install in parity mode. With relays
  enabled, each vmagent writes to the in-cluster `vm`, the main host relay, and
  its own node's host relay. Both agents use the same `run_id=idle,arm=none`
  external labels.
- `alloyLogs.enabled: false` leaves the new DaemonSet off until log cutover.
  Its ConfigMap is present and tails from the end when enabled.
- `federate.nodePort: 0` omits the optional `vm-federate` NodePort Service.
  Set it only for a planned compatibility window.

The vm Deployment remains pinned to `app-main` and uses a 10Gi `local-path`
claim with 30-day retention. Both vmagent Deployments are pinned to their
matching app node. KSM is one replica; NATS and PostgreSQL exporters use two
replicas spread across `app-a1` and `app-a2` with 30-second not-ready and
unreachable tolerations.

The scrape jobs keep the legacy names `jammy`, `nats`, `postgres`, `vm`,
`kube-state-metrics`, `kubelet`, and `cadvisor`. Pod discovery is scoped to
`jammy`. The `vm` job targets `vm:8428`, `vmagent-a1:8429`, and
`vmagent-a2:8429`; exporter Service names remain `nats-exporter`,
`postgres-exporter`, and `kube-state-metrics`.

## Site values and Secrets

`values-site-a.yaml` uses reserved `.example.invalid` hostnames for the three
host relays, NATS management endpoints, and the existing log relay. Replace
those placeholders with the site A `br-svc` hostnames before any live install.
The chart contains no site IPs or credentials. Configure the
`postgresExporter.dsnSecretName` value to refer to an existing Secret; the
default is `pg-mon`, key `DATA_SOURCE_NAME`. The chart never renders a Secret
or a DSN value.

## Render and offline validation

```sh
helm lint deploy/monitoring -f deploy/monitoring/values-site-a.yaml
helm template monitoring deploy/monitoring -n monitoring \
  -f deploy/monitoring/values-site-a.yaml
HELM_PLUGINS="$HELM_PLUGINS" helm unittest deploy/monitoring
helm template monitoring deploy/monitoring -n monitoring \
  -f deploy/monitoring/values-site-a.yaml |
  kubeconform -strict -summary
```

The helm-unittest suite checks the service and job names, image tags, PVC count,
Secret references, affinity and spread rules, external labels, optional relay
URLs, optional NodePort, and alloy cutover behavior. `values-site-a.yaml` is an
offline placeholder overlay and must not be used for a live installation until
its hostnames are replaced and the separate live-step checks are approved.

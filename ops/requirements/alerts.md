# Alert requirements for jammy HA (2026-12-05)

Owner: observability repository (U9). This file states requirements only; no rule is implemented in jammy-application.
Source: Task 5 (K1, K3) of the 2026-12-05 HA/DR plan.

| ID | Condition | For | Severity | Why |
|---|---|---|---|---|
| HA-1 | A node with label `jammy.io/role=app` has `Ready` condition not `True` | 30s | critical | Pods on it are evicted after `tolerationSeconds: 30`; operators must know a node is gone. |
| HA-2 | A pod in namespace `jammy` is `Pending` | 60s | warning | `ScheduleAnyway` spread and PDB must not block scheduling; a Pending pod means capacity or a pinned node is missing. |
| HA-3 | A Deployment in namespace `jammy` has `status.unavailableReplicas > 0` | 2m | warning | Rolling updates use `maxUnavailable: 0`; unavailability that lasts means a stuck rollout. |
| HA-4 | Deployment `instruction-api` has fewer than 2 ready replicas on site A | 1m | critical | The control path needs two replicas on different `jammy.io/role=app` nodes. |
| HA-5 | Both ready `instruction-api` pods run on the same node | 10m | warning | Spread is soft (`ScheduleAnyway`); after a node returns, pods may stay packed. |
| HA-6 | A PodDisruptionBudget in namespace `jammy` has `status.disruptionsAllowed == 0` | 15m | info | Node drain will wait on this workload. |
| HA-7 | A `Preempted` event names a pod with priorityClassName `jammy-control` or `jammy-data` as the victim | 0s | critical | jammy pods must preempt others, never be preempted by non-system pods. |
| HA-8 | On site B, a pod with priority 0 is preempted by a jammy pod | 0s | info | Expected only during site failover (U21); outside a drill it means unplanned failover. |
| HA-9 | `ingest-a1` or `ingest-a2` is not Ready | 30s | critical | Each receiver instance is pinned to its node and cannot move. |

Out of scope here: database WAL growth and s3-main availability (see the data/DR requirements).

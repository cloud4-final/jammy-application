# ADR-0001: Pipeline Modes and Lease Mechanisms

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** D1 (`Final-Project` `feat/backend-platform`, `docs/superpowers/plans/2026-12-15-backend-improvement.md`)

## Context

`jammy-application` currently supports two pipeline modes (`PIPELINE_MODE`: `jetstream` and `direct-db`, validated in [`libs/go/config/config.go`](../../libs/go/config/config.go#L67-L86)) across multiple core services:

- [`apps/ingest-go/main.go`](../../apps/ingest-go/main.go#L267-L292) switches between direct PostgreSQL writes (`sinkdb.New` at [`main.go`](../../apps/ingest-go/main.go#L273)) and JetStream publishing (`sinkjs.New` at [`main.go`](../../apps/ingest-go/main.go#L284)).
- [`apps/processor-go/main.go`](../../apps/processor-go/main.go#L133-L216) configures mode-specific inputs/outputs and executes either direct PostgreSQL polling (`sourcedb.Poll` at [`main.go`](../../apps/processor-go/main.go#L354)) or JetStream consumption (`sourcejs.Process` at [`main.go`](../../apps/processor-go/main.go#L430)).
- [`apps/archiver-go/main.go`](../../apps/archiver-go/main.go#L128-L298) initializes mode-specific dependencies and executes either PostgreSQL partition exporting (`exportdb.Exporter` at [`main.go`](../../apps/archiver-go/main.go#L403-L425)) or JetStream archiving (`sourcejs.Run` at [`main.go`](../../apps/archiver-go/main.go#L444)).

In addition to dual pipeline modes, coordination and fencing rely on three distinct lease mechanisms:

1. **Dispatcher site lease and leader lock:** [`apps/dispatcher/internal/lease/dynamo.go`](../../apps/dispatcher/internal/lease/dynamo.go#L25-L36) configures `LEASE_MODE` (`dynamodb` or `disabled`), while [`apps/dispatcher/internal/leader/leader.go`](../../apps/dispatcher/internal/leader/leader.go#L18-L75) uses a PostgreSQL session advisory lock (`pg_try_advisory_lock`) paired with `jammy.leader_generation`.
2. **Database write fence and ingest lease gate:** [`libs/go/leasefence/fence.go`](../../libs/go/leasefence/fence.go#L44-L108) and [`apps/ingest-go/internal/leasegate/gate.go`](../../apps/ingest-go/internal/leasegate/gate.go#L48-L68) read `jammy.site_lease_state` to fence writes and reject stale-site ingestion.
3. **Kubernetes Lease:** [`libs/go/k8slease/k8slease.go`](../../libs/go/k8slease/k8slease.go#L1-L115) uses `coordination.k8s.io/v1` `Lease` via `k8s.io/client-go` for [`apps/portal-publisher/main.go`](../../apps/portal-publisher/main.go#L72) (loaded at `:72`, executed at [`main.go`](../../apps/portal-publisher/main.go#L149-L172)).

Per the improvement plan, DR and AWS deployment requirements must be confirmed before consolidating pipeline modes or lease mechanisms.

## Options

### Option 1: Keep dual pipeline modes and the three specialized lease mechanisms

- Continue maintaining both `jetstream` and `direct-db` code paths and all three lease implementations (`dynamodb`/`disabled`, `site_lease_state` + PG advisory lock, and Kubernetes `Lease`).

### Option 2: Standardize on `jetstream` mode and retire `direct-db`

- Make `jetstream` the sole supported production pipeline mode, removing `direct-db` ingestion, processing, and archiving paths after verifying MVP/local Compose alternatives.
- Keep lease mechanisms scoped to their current roles until DR/AWS requirements are finalized.

### Option 3: Unify lease coordination on a single backend

- Consolidate leader election and site-level fencing onto PostgreSQL (or Kubernetes `Lease` where cluster-local) once DR and multi-site/AWS failover requirements are defined.

## Decision

## Consequences

- **Positive (if simplified):** Retiring `direct-db` or unifying leases reduces test matrix size, operational divergence between profiles, and duplicate cursor/locking logic.
- **Negative / Risks:** Removing `direct-db` affects MVP/Compose profiles that rely on PostgreSQL-only operation; changing lease backends before DR/AWS requirements are settled risks breaking cross-site fencing guarantees.
- **Neutral:** Retaining the status quo requires continued testing and maintenance of both pipeline modes and all three lease mechanisms.

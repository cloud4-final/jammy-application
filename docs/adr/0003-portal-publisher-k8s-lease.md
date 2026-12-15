# ADR-0003: `portal-publisher` Kubernetes Lease Dependency

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** D3 (`Final-Project` `feat/backend-platform`, `docs/superpowers/plans/2026-12-15-backend-improvement.md`)

## Context

The root [`go.mod`](../../go.mod#L36) includes `k8s.io/client-go v0.37.3`, which is used by [`libs/go/k8slease/k8slease.go`](../../libs/go/k8slease/k8slease.go#L14-L17) (leader election over `coordination.k8s.io/v1` `Lease` resources, [`k8slease.go`](../../libs/go/k8slease/k8slease.go#L105-L115)) and directly imported by [`apps/portal-publisher/main.go`](../../apps/portal-publisher/main.go#L22) (`kubernetes.Interface` and `k8slease.InClusterClient()` at [`main.go`](../../apps/portal-publisher/main.go#L149-L156)).

At the service level, `k8s.io/client-go` usage is limited to `portal-publisher` (`LEADER_ELECTION=disabled` or `kubernetes`, [`main.go`](../../apps/portal-publisher/main.go#L72)). By contrast, long-lived leader election in `dispatcher` uses a PostgreSQL session advisory lock ([`apps/dispatcher/internal/leader/leader.go`](../../apps/dispatcher/internal/leader/leader.go#L65)), while `archiver-go` uses a per-transaction advisory lock in `direct-db` mode ([`apps/archiver-go/internal/exportdb/export.go`](../../apps/archiver-go/internal/exportdb/export.go#L69)).

## Options

### Option 1: Keep `k8slease` (`k8s.io/client-go`) for `portal-publisher`

- Retain `k8s.io/client-go` in the root module and continue using Kubernetes `Lease` resources for `portal-publisher` leader election.

### Option 2: Replace `k8slease` with a PostgreSQL advisory lock

- Use a PostgreSQL session advisory lock (following the pattern of long-lived leader election in `dispatcher/internal/leader`) for `portal-publisher`, and remove `libs/go/k8slease` and `k8s.io/client-go` from `go.mod`.
- Note: Any DB role/permission changes required for advisory locks belong to the DB owner.

### Option 3: Isolate `portal-publisher` / `k8slease` into a separate Go module

- Keep Kubernetes `Lease` election if Kubernetes-native failover is preferred, but move `k8s.io/client-go` out of the root `go.mod` into a dedicated submodule to isolate dependency updates.

## Decision

## Consequences

- **Dependency footprint:** Keeping `k8s.io/client-go` in the root `go.mod` couples all Go services' dependency resolution and security/version bumps to Kubernetes client releases for a single service.
- **Operational model:** Switching to PostgreSQL advisory locks eliminates Kubernetes RBAC (`leases`) requirements for `portal-publisher`, but couples `portal-publisher` leadership to PostgreSQL connection health rather than Kubernetes API availability.

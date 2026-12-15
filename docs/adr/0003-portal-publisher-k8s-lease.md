# ADR-0003: `portal-publisher` Kubernetes Lease Dependency

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** D3

## Context

The root [`go.mod`](../../go.mod#L36) includes `k8s.io/client-go v0.37.3` solely for [`libs/go/k8slease/k8slease.go`](../../libs/go/k8slease/k8slease.go#L14-L17), which implements leader election over `coordination.k8s.io/v1` `Lease` resources ([`k8slease.go`](../../libs/go/k8slease/k8slease.go#L105-L115)).

[`apps/portal-publisher/main.go`](../../apps/portal-publisher/main.go#L15-L74) is the only service in `jammy-application` that uses `k8slease` (with `LEADER_ELECTION=disabled` or `kubernetes`). Other services that require single-leader coordination use PostgreSQL advisory locks instead, such as [`apps/dispatcher/internal/leader/leader.go`](../../apps/dispatcher/internal/leader/leader.go#L65) and [`apps/archiver-go/internal/exportdb/export.go`](../../apps/archiver-go/internal/exportdb/export.go#L69).

## Options

### Option 1: Keep `k8slease` (`k8s.io/client-go`) for `portal-publisher`

- Retain `k8s.io/client-go` in the root module and continue using Kubernetes `Lease` resources for `portal-publisher` leader election.

### Option 2: Replace `k8slease` with a PostgreSQL advisory lock

- Use a PostgreSQL session advisory lock (following the pattern in `dispatcher/internal/leader`) for `portal-publisher`, and remove `libs/go/k8slease` and `k8s.io/client-go` from `go.mod`.
- Note: Any DB role/permission changes required for advisory locks belong to the DB owner.

### Option 3: Isolate `portal-publisher` / `k8slease` into a separate Go module

- Keep Kubernetes `Lease` election if Kubernetes-native failover is preferred, but move `k8s.io/client-go` out of the root `go.mod` into a dedicated submodule to isolate dependency updates.

## Decision

## Consequences

- **Dependency footprint:** Keeping `k8s.io/client-go` in the root `go.mod` couples all Go services' dependency resolution and security/version bumps to Kubernetes client releases for a single service.
- **Operational model:** Switching to PostgreSQL advisory locks eliminates Kubernetes RBAC (`leases`) requirements for `portal-publisher`, but couples `portal-publisher` liveness/leadership to PostgreSQL connection health.

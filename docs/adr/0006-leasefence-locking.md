# ADR-0006: `leasefence` Mutex Locking Around Database I/O

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** A6

## Context

Verified in `verify-T3.md` (REVISE — verifier-corrected) and `verify-G1.md`:

- [`libs/go/leasefence/fence.go`](../../libs/go/leasefence/fence.go#L73-L86) (`Fence.Check`) acquires `f.mu.Lock()` ([`fence.go`](../../libs/go/leasefence/fence.go#L77)) and, when the local cache is expired, calls `f.checkUncached(ctx, db)` ([`fence.go`](../../libs/go/leasefence/fence.go#L89-L108)), which performs synchronous DB I/O (`db.QueryRow(...).Scan(...)` against `jammy.site_lease_state`, [`fence.go`](../../libs/go/leasefence/fence.go#L93-L94)) while holding `f.mu`.
- [`libs/go/leasefence/fence.go`](../../libs/go/leasefence/fence.go#L110-L127) (`Fence.Transaction`) calls `f.Check(ctx, tx)` before `write(tx)`, and then acquires `f.mu.Lock()` again before commit ([`fence.go`](../../libs/go/leasefence/fence.go#L123-L125)) to unconditionally run `f.checkUncached(ctx, tx)`.
- `LEASE_FENCE_SECONDS` defaults to `10` ([`fence.go`](../../libs/go/leasefence/fence.go#L44)) and `LEASE_TTL_SECONDS` defaults to `15` ([`fence.go`](../../libs/go/leasefence/fence.go#L48)). Lease validity is evaluated as `remaining := f.maxAge - dbNow.Sub(renewedAt) > 0` ([`fence.go`](../../libs/go/leasefence/fence.go#L98-L99)), allowing writes for up to 10 s after the last lease renewal; the in-memory cache (`f.cachedUntil`) is bounded by `min(time.Second, remaining)` ([`fence.go`](../../libs/go/leasefence/fence.go#L100-L103)).
- In live Site A (`verify-T3.md`), `processor-go` ([`apps/processor-go/main.go`](../../apps/processor-go/main.go#L79), [`store.go`](../../apps/processor-go/internal/state/store.go#L109)) and `instruction-api` ([`apps/instruction-api/main.go`](../../apps/instruction-api/main.go#L95), [`repo.go`](../../apps/instruction-api/internal/repo/repo.go#L126)) run with `WRITE_FENCE="true"`, sharing a single `*Fence` across concurrent goroutines.
- As noted by the T3 verifier, `3a3a393` does not include `pprof` mutex/block profiling endpoints or parallel `leasefence` benchmarks; adding instrumentation or benchmarks is required before quantifying contention.

## Options

### Option 1: Keep `f.mu` held across `checkUncached` (status quo)

- Retain the current mutex-serialized check and pre-commit re-verification, accepting serialization of concurrent `Transaction` calls on the `site_lease_state` query.

### Option 2: Avoid holding `f.mu` during DB I/O

- Release `f.mu` around `QueryRow` (using `singleflight` for cached `Check` refreshes and lock-free/per-tx queries for pre-commit `checkUncached`) so concurrent transactions do not serialize on a single mutex during DB round-trips.

### Option 3: Redesign fencing alongside DR lease requirements

- Revisit both mutex contention and the 10 s staleness window (`LEASE_FENCE_SECONDS`) together when DR failover timing requirements are finalized (see [ADR-0001](./0001-pipeline-modes-and-leases.md)).

## Decision

## Consequences

- **Performance:** Holding `f.mu` across DB I/O serializes all pre-commit lease checks on a shared `*Fence` instance (notably `instruction-api` HTTP handlers), amplifying tail latency if DB RTT spikes or `site_lease_state` experiences lock contention.
- **Correctness:** Any lock-free refactor must preserve the pre-commit check semantics and ensure stale cached state cannot overwrite newer observations.

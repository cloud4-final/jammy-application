# ADR-0008: Replacing `archiver-go` Atomic Partition Detach with `DETACH PARTITION ... CONCURRENTLY`

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** A4 / T7 replacement conditions (`Final-Project` `feat/backend-platform`, `docs/superpowers/plans/2026-12-15-backend-improvement/verify-T2.md`, `verify-G1.md`)

## Context

Observed on 2026-12-15 in `verify-T2.md` (REVISE) and `verify-G1.md` (`Final-Project`, `feat/backend-platform`):

- In `PIPELINE_MODE=direct-db`, [`apps/archiver-go/internal/exportdb/export.go`](../../apps/archiver-go/internal/exportdb/export.go#L64-L167) runs a single atomic PostgreSQL transaction holding an advisory lock ([`export.go`](../../apps/archiver-go/internal/exportdb/export.go#L69)), setting `SET LOCAL lock_timeout='2s'` (lock acquisition wait limit) and acquiring `LOCK TABLE ONLY jammy.raw_events IN ACCESS EXCLUSIVE MODE` ([`export.go`](../../apps/archiver-go/internal/exportdb/export.go#L139)) and child `ACCESS EXCLUSIVE` ([`export.go`](../../apps/archiver-go/internal/exportdb/export.go#L142)), upserting `jammy.archive_exports` ([`export.go`](../../apps/archiver-go/internal/exportdb/export.go#L152-L155)), running non-concurrent `ALTER TABLE jammy.raw_events DETACH PARTITION` ([`export.go`](../../apps/archiver-go/internal/exportdb/export.go#L159)), and dropping the child table ([`export.go`](../../apps/archiver-go/internal/exportdb/export.go#L162)).
- On lock timeout (`55P03`), [`export.go`](../../apps/archiver-go/internal/exportdb/export.go#L168-L172) preserves `e.pending = prepared` only when `prepared != nil` so Parquet uploads are not repeated. On `origin/main`, [`apps/archiver-go/main.go`](../../apps/archiver-go/main.go#L403-L423) retries after a fixed `1s` wait (`sourcejs.RetryWait`, [`apps/archiver-go/internal/sourcejs/run.go`](../../apps/archiver-go/internal/sourcejs/run.go#L17)). Bounded exponential backoff (`min(2s * 2^(n-1), 60s)`) is a planned T7 change in open [PR #107](https://github.com/cloud4-final/jammy-application/pull/107), not yet merged to `origin/main`.
- **Live observations (2026-12-15, `verify-T2.md`):** Site A archivers run `PIPELINE_MODE=jetstream`, so `exportdb` does not execute there (`jammy.raw_events` and `jammy.archive_exports` had `0` rows on `db-main`); `55P03` frequency in `direct-db` is unmeasured on Site A, and Site B / AWS were not investigated in `verify-T2.md`. `direct-db` is used in the MVP profile.

Per the improvement plan (T7), replacing the atomic `ACCESS EXCLUSIVE` + `DETACH PARTITION` path with `ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY` (which cannot run inside a single transaction block) requires satisfying **three proof conditions** beforehand:

1. **Write exclusion proof:** Guarantee that no concurrent writes (including late events) can enter the target child partition during or after `DETACH CONCURRENTLY`.
2. **Checksum integrity:** Guarantee that the archived Parquet files and manifest checksums match the exact row set of the detached partition.
3. **Intermediate-step recovery proof:** Prove safe, idempotent recovery from crashes or lock losses at every committed intermediate step—including after the child lock or exporter advisory lock is released, and after the child partition is fully detached but before `archive_exports` / `DROP TABLE` completes.

## Options

### Option 1: Keep the atomic `ACCESS EXCLUSIVE` + `DETACH PARTITION` path with T7 bounded backoff

- Continue using the single-transaction atomic detach/drop path with bounded `55P03` retry backoff (as planned in PR #107), avoiding multi-step state machine complexity for `direct-db`.

### Option 2: Migrate `direct-db` to `DETACH PARTITION ... CONCURRENTLY` after proving the 3 conditions

- Implement a multi-step state machine (detached-but-undropped tracking, write-gate proof, checksum verification, and crash recovery at every step) only after all three proof conditions are verified.

### Option 3: Deprecate `direct-db` archiving in favor of `jetstream` mode

- Retire `exportdb` rather than re-architecting it for concurrent detach (see [ADR-0001](./0001-pipeline-modes-and-leases.md)).

## Decision

## Consequences

- **Correctness vs. Lock Contention:** The atomic path guarantees all-or-nothing consistency between `archive_exports`, `DETACH`, and `DROP` at the cost of acquiring `ACCESS EXCLUSIVE` on `jammy.raw_events` (acquisition wait bounded by `lock_timeout='2s'`; actual lock hold duration is unmeasured).
- **Complexity of `CONCURRENTLY`:** `DETACH PARTITION ... CONCURRENTLY` eliminates parent `ACCESS EXCLUSIVE` blocking during detach, but splits one atomic transaction into multiple committed phases that require explicit crash-recovery state.

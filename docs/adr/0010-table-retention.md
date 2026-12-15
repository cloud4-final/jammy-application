# ADR-0010: Table Retention for `summary_1m` and `incidents`

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** A7 (`Final-Project` `feat/backend-platform`, `docs/superpowers/plans/2026-12-15-backend-improvement/verify-T3.md`, `verify-G1.md`)

## Context

Observed on 2026-12-15 in `verify-T3.md` (REVISE — verifier-confirmed) and `verify-G1.md` (`Final-Project`, `feat/backend-platform`):

- **Application code (`origin/main`):**
  - [`apps/processor-go/internal/state/store.go`](../../apps/processor-go/internal/state/store.go#L92-L95) (`Store.prune`) and [`apps/ingest-go/internal/sinkdb/sink.go`](../../apps/ingest-go/internal/sinkdb/sink.go#L31-L33) (`Sink.Prepare`) only prune `jammy.processed_batches` older than 1 day.
  - [`contracts/db/migrations/0001_init.up.sql`](../../contracts/db/migrations/0001_init.up.sql#L148-L179) (`ensure_partitions`) creates daily `summary_1m_YYYYMMDD` and hourly `raw_events_YYYYMMDDHH24` partitions, with no drop/retention logic.
  - [`apps/archiver-go/internal/exportdb/export.go`](../../apps/archiver-go/internal/exportdb/export.go#L159-L162) only detaches and drops `raw_events` partitions (in `direct-db` mode). No retention code for `summary_1m` or `incidents` was found in the repository.
- **Cluster & DB schedulers (`2026-12-15`, `verify-T3.md`):** Within the inspected `jammy-k8s@88d56b2` manifests and Site A live cluster/DB schedulers, no retention job was observed: live `CronJob` count was `0`, `Job` listing contained only `1` gateway-CRD install Job (no retention Job), `db-main` had only `plpgsql` installed (no `pg_cron`), and no retention cron or `systemd` timer was found on `db-main`.
- **Live table growth (`2026-12-15`, `verify-T3.md`):**
  - `jammy.summary_1m`: **71 MB** across 16 child partitions, **65,519 rows** (verifier re-query at `2026-12-15 04:38:28 UTC`; 9-day span from earlier T3 query).
  - `jammy.incidents`: **1,112 kB (~1.1 MB)**, **3,740 rows** (verifier re-query at `2026-12-15 04:38:28 UTC`; 14-day span from earlier T3 query).
  - Current DB values after `2026-12-15 04:38:28 UTC` are unverified.

**Ownership boundary:** Database roles, permissions, and DB-level settings (`ALTER ROLE`, `ALTER SYSTEM`, `pg_cron` installation) belong to another teammate. Any retention mechanism requiring new DB roles, privileges, or extensions must be coordinated with the DB owner.

## Options

### Option 1: Application-level retention loop (e.g., in `processor-go` or a dedicated worker)

- Drop `summary_1m_YYYYMMDD` partitions and delete `incidents` rows older than a configurable retention window from application code, similar to `processed_batches` pruning.

### Option 2: Kubernetes `CronJob` in `jammy-k8s`

- Run a scheduled `CronJob` executing retention SQL using existing application credentials (or a DB-owner-provisioned retention role) without adding background DDL to `processor-go`.

### Option 3: DB-owner managed retention (`pg_cron` / host timer)

- Have the DB owner configure `pg_cron` or a host-level `systemd` timer on `db-main` to drop expired `summary_1m` partitions and prune `incidents`.

## Decision

## Consequences

- **Unbounded growth:** Without retention, `summary_1m` (daily partitions) and `incidents` grow indefinitely, increasing backup size (`pgBackRest`) and query/vacuum overhead.
- **Coordination:** `summary_1m` is read by `operator-dashboard` and `portal-publisher` (and `evt-relay` if deployed), so any retention window must exceed dashboard/audit lookback requirements.

# ADR-0010: Table Retention for `summary_1m` and `incidents`

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** A7

## Context

Verified in `verify-T3.md` (REVISE — verifier-confirmed) and `verify-G1.md`:

- **Application code:**
  - [`apps/processor-go/internal/state/store.go`](../../apps/processor-go/internal/state/store.go#L92-L95) (`Store.prune`) and [`apps/ingest-go/internal/sinkdb/sink.go`](../../apps/ingest-go/internal/sinkdb/sink.go#L31-L33) (`Sink.Prepare`) only prune `jammy.processed_batches` older than 1 day.
  - [`contracts/db/migrations/0001_init.up.sql`](../../contracts/db/migrations/0001_init.up.sql#L148-L179) (`ensure_partitions`) creates daily `summary_1m_YYYYMMDD` and hourly `raw_events_YYYYMMDDHH24` partitions, with no drop/retention logic.
  - [`apps/archiver-go/internal/exportdb/export.go`](../../apps/archiver-go/internal/exportdb/export.go#L159-L162) only detaches and drops `raw_events` partitions (in `direct-db` mode). No code in `jammy-application` prunes `summary_1m` or `incidents`.
- **Cluster & DB schedulers (`verify-T3.md`):** No retention `CronJob` or `Job` exists in `jammy-k8s` or the live cluster (0 `CronJob`s), `pg_cron` is not installed on `db-main` (`plpgsql` only), and no `db-main` host cron/systemd timer cleans these tables.
- **Live table growth (`verify-T3.md`, verifier re-query):**
  - `jammy.summary_1m`: **71 MB** across 16 partitions, **65,519 rows** (9 days accumulated, no retention).
  - `jammy.incidents`: **1,112 kB (~1.1 MB)**, **3,740 rows** (14 days accumulated, no retention).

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

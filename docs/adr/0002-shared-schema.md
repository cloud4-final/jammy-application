# ADR-0002: Shared PostgreSQL Schema (`jammy`)

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** D2

## Context

More than 10 services and components in `jammy-application` share a single PostgreSQL schema (`jammy`), defined across [`contracts/db/migrations/0001_init.up.sql`](../../contracts/db/migrations/0001_init.up.sql) through [`contracts/db/migrations/0008_instruction_idempotency_key.up.sql`](../../contracts/db/migrations/0008_instruction_idempotency_key.up.sql). Services reading from or writing to `jammy.*` tables include `ingest-go`, `processor-go`, `archiver-go`, `dispatcher`, `instruction-api`, `operator-dashboard`, `portal-publisher`, `evt-relay`, `replayer-go`, and `migrate`.

**Ownership boundary:** Database roles, permissions, and server/role-level settings (`ALTER ROLE`, `ALTER SYSTEM`, `GRANT`/`REVOKE`) are owned by another teammate and are outside the scope of application-side changes. This ADR describes the schema-sharing trade-offs and options without deciding role or database configuration changes.

## Options

### Option 1: Keep the single shared `jammy` schema

- All services continue to access tables in `jammy.*` via a shared migration stream, relying on application conventions (e.g., `default_transaction_read_only=on` for read-only consumers such as `operator-dashboard`) and transactional boundaries.

### Option 2: Split into per-service or per-domain schemas

- Separate tables into domain-specific schemas (e.g., telemetry/ingestion, control/dispatch, relay/portal) with explicit read views or service APIs for cross-domain queries.

### Option 3: Keep the shared `jammy` schema with per-service role privileges (DB-owner managed)

- Retain the single `jammy` schema layout to avoid cross-schema joins/migrations, while the DB owner enforces least-privilege table grants per service role.

## Decision

## Consequences

- **Shared schema trade-offs:** Keeping one schema simplifies transactional consistency across tables (e.g., `dispatcher` ranking + `control_events`, `processor-go` `summary_1m` + `processed_batches`) and keeps migrations linear, at the cost of tight coupling and broad blast radius if any service issues unintended DDL/DML.
- **Splitting trade-offs:** Separating schemas reduces coupling and clarifies table ownership, but introduces cross-schema migration coordination and breaks direct single-transaction joins unless replaced by APIs or replicated views.

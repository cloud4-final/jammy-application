# ADR-0002: Shared PostgreSQL Schema (`jammy`)

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** D2 (`Final-Project` `feat/backend-platform`, `docs/superpowers/plans/2026-12-15-backend-improvement.md`)

## Context

Ten services and components in `jammy-application` share a single PostgreSQL schema (`jammy`), defined across [`contracts/db/migrations/0001_init.up.sql`](../../contracts/db/migrations/0001_init.up.sql) through [`contracts/db/migrations/0008_instruction_idempotency_key.up.sql`](../../contracts/db/migrations/0008_instruction_idempotency_key.up.sql): `ingest-go`, `processor-go`, `archiver-go`, `dispatcher`, `instruction-api`, `operator-dashboard`, `portal-publisher`, `evt-relay`, `replayer-go`, and `migrate`.

**Ownership boundary:** Database roles, permissions, and server/role-level settings (`ALTER ROLE`, `ALTER SYSTEM`, `GRANT`/`REVOKE`) are owned by another teammate and are outside the scope of application-side changes. This ADR describes the schema-sharing trade-offs and options without deciding role or database configuration changes.

## Options

### Option 1: Keep the single shared `jammy` schema

- All services continue to access tables in `jammy.*` via a shared migration stream, relying on application conventions (e.g., `default_transaction_read_only=on` for read-only consumers such as `operator-dashboard`) and transactional boundaries.

### Option 2: Split into per-service or per-domain schemas

- Separate tables into domain-specific schemas (e.g., telemetry/ingestion, control/dispatch, relay/portal) within the same PostgreSQL database, updating existing `jammy.*` SQL queries and coordinating cross-schema/table access permissions with the DB owner.

### Option 3: Keep the shared `jammy` schema with per-service role privileges (DB-owner managed)

- Retain the single `jammy` schema layout to avoid rewriting SQL schema qualifiers, while the DB owner enforces least-privilege table grants per service role.

## Decision

## Consequences

- **Shared schema trade-offs:** Keeping one schema avoids rewriting existing SQL qualifiers and keeps migrations linear, at the cost of tight coupling and broad blast radius if any service issues unintended DDL/DML under shared privileges.
- **Splitting trade-offs:** Separating schemas clarifies table ownership and access boundaries, but requires modifying existing SQL queries across services and configuring schema/table permissions (`USAGE`, `SELECT`/`INSERT`/`UPDATE`) for any cross-schema reads or writes.

# ADR-0007: `evt-relay` 32-bit `xmin` to `xid8` Cursor Arithmetic

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** A8

## Context

Verified in `verify-T3.md` (REVISE — verifier-corrected) and `verify-G1.md`:

- [`contracts/db/migrations/0007_evt_relay_cursor.up.sql`](../../contracts/db/migrations/0007_evt_relay_cursor.up.sql#L15-L21) defines `jammy.evt_xid8(x xid)` using 32-bit arithmetic against `pg_snapshot_xmax(pg_current_snapshot())` to lift `t.xmin` into `xid8`.
- [`apps/evt-relay/internal/tables/tables.go`](../../apps/evt-relay/internal/tables/tables.go#L128-L135) and [`apps/evt-relay/internal/source/source.go`](../../apps/evt-relay/internal/source/source.go#L42-L50) poll rows within a `REPEATABLE READ` transaction using `WHERE (src_xid, key_text) > ($1::xid8, $2) AND src_xid < $3::xid8` (plus a `minute` lookback filter when `spec.Lookback` is enabled).
- **Failure condition (`verify-T3.md`):** PostgreSQL `VACUUM FREEZE` sets `HEAP_XMIN_FROZEN` while preserving the original `t_xmin` value. Once one XID epoch (`2^32` transactions) elapses and `xmax_low32 >= xmin`, `evt_xid8(xmin)` computes `(current_epoch << 32) | xmin` (a `+2^32` jump). Special XIDs (`FrozenTransactionId = 2`, `BootstrapTransactionId = 1`) have the same ambiguity when `epoch >= 1` and `xmax_low32 >= 2`.
- **Actual re-publication condition (T3 verifier correction):** A jumped `src_xid` causes `evt-relay` to re-publish an old row only when it also passes the `(src_xid, key_text) > ($1::xid8, $2)` cursor, `src_xid < snapshot_xmin` frontier, and any table lookback filter.
- **Live DB state (`verify-T3.md`):** On `db-main`, `epoch = 0`, `age(datfrozenxid) = 2,966,762` (2,967,101 on verifier re-query; ~0.14% of `2^31`), and `evt-relay` is not deployed (`jammy.evt_relay_cursor` has 0 rows).

**Ownership boundary:** Database-level settings and roles belong to another teammate; schema migrations and rollback plans must be coordinated before modifying `0007_evt_relay_cursor`.

## Options

### Option 1: Keep `evt_xid8(xmin)` while `epoch = 0` and document the 1-epoch horizon

- Defer schema changes while `epoch = 0` and `evt-relay` is undeployed, documenting the `2^32` transaction wrap-epoch limitation.

### Option 2: Replace `xmin`-based cursoring with a monotonic `bigint` sequence / outbox column

- Add a `bigint` sequence or monotonic `xid8` column populated on write (with a migration and rollback plan), removing `evt_xid8(xmin)` epoch inference.

### Option 3: Ignore frozen tuples or clamp `evt_xid8` using `txid_current_if_assigned()` / write-time `xid8`

- Store explicit `xid8` (e.g., `pg_current_xact_id()`) in a dedicated column on relayable tables so `VACUUM FREEZE` cannot alter cursor ordering.

## Decision

## Consequences

- **Risk horizon:** At current transaction rates (`age(datfrozenxid) ≈ 2.97M`), `epoch` wrap (`2^32`) is distant, but if `evt-relay` is deployed and a database crosses `epoch >= 1`, frozen historical rows can jump `+2^32` and be re-published when cursor/frontier/lookback conditions allow.
- **Migration cost:** Replacing `xmin` requires schema changes across all 7 relayable tables (`instructions`, `commands`, `compliance`, `leader_generation`, `site_lease_state`, `summary_1m`, `incidents`) and a coordinated rollback plan.

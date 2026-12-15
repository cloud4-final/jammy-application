# ADR-0005: `ingest-go` Authentication on `POST /v1/batches`

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** A5 (`Final-Project` `feat/backend-platform`, `docs/superpowers/plans/2026-12-15-backend-improvement/verify-T1.md`, `verify-G1.md`)

## Context

Observed on 2026-12-15 in `verify-T1.md` (PASS) and `verify-G1.md` (`Final-Project`, `feat/backend-platform`):

- **Application layer (`origin/main`):** [`apps/ingest-go/internal/server/server.go`](../../apps/ingest-go/internal/server/server.go#L329-L388) checks `isReplay(r.Header)` (`X-Jammy-Replay-*` prefix). Only replay requests undergo header validation (`replayHeaders`, [`server.go`](../../apps/ingest-go/internal/server/server.go#L340-L357)) and HMAC signature verification (`signed.VerifyReplay`, [`server.go`](../../apps/ingest-go/internal/server/server.go#L380-L388)). Normal (non-replay) `POST /v1/batches` requests have no application-level authentication.
- **Infrastructure exposure (2026-12-15 observations in `verify-T1.md`, owned elsewhere):**
  - The Kubernetes `NetworkPolicy` (`jammy-platform-ingress`, Site A and Site B) allows ingress to port `http` (`8080`) with an empty `from` selector.
  - `NodePort` services expose ingest (`31801`/`31802` on Site A, `31801` on Site B), with no Kubernetes `Ingress` resources observed (`No resources found`).
  - On `jammy-a1`, `tailscaled` advertises subnet routes (`10.11.20.0/24`, `10.11.21.0/24`) with `NoSNAT: true`. `jammy-b2` Tailscale preferences and per-peer ACL/route-acceptance/firewall reachability were **not verified** (`UNVERIFIABLE` in `verify-T1.md` independent verification #9). Consequently, a sender whose network path is permitted can submit non-replay `POST /v1/batches` requests without application-level authentication.

**Ownership boundary:** `NetworkPolicy` rules, `NodePort` service exposure, and Tailscale subnet routing are infrastructure owned elsewhere (`jammy-k8s` / `jammy-5th`). This ADR describes the observed exposure and application-level options without deciding infrastructure changes.

## Options

### Option 1: Rely on network-perimeter isolation (status quo in `ingest-go`)

- Keep normal `POST /v1/batches` unauthenticated in `ingest-go` and document that callers must be restricted by infrastructure network controls (Tailscale ACLs, host firewalls, `NetworkPolicy`).

### Option 2: Require application-level authentication on all `POST /v1/batches` requests

- Extend HMAC authentication (similar to `VerifyReplay`) or bearer/mTLS authentication to normal ingestion requests from gateways/simulators, rejecting unauthenticated requests with `401`.

### Option 3: Combine infrastructure `NetworkPolicy` / service tightening with optional app auth

- Coordinate with the infrastructure owners to restrict `NetworkPolicy` `from` selectors and/or replace `NodePort` exposure, while keeping `ingest-go` ready to enforce per-key HMAC if untrusted networks remain reachable.

## Decision

## Consequences

- **Security:** While `POST /v1/batches` has no application authentication and `NetworkPolicy` has no `from` restriction, any sender whose network route is permitted can submit batches directly to ingest.
- **Compatibility:** Enabling mandatory app-level authentication on `POST /v1/batches` requires key distribution and signing support across all senders (gateways, load generators, E2E tests).

## UI Impact

- `ADR-0005` is a release gate for the `operator-dashboard` and `portal-web` UI work.
- `POST /v1/batches` is an ingestion endpoint rather than a browser UI route, so there is no direct login flow impact. However, if `ingest-go` begins rejecting unauthenticated requests (`401`), operator-facing health/ingestion status views and any UI-triggered test/diagnostic batch tools must handle auth configuration and `401` responses.

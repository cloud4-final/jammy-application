# ADR-0005: `ingest-go` Authentication on `POST /v1/batches`

- **Status:** Proposed
- **Date:** 2026-12-15
- **Plan Reference:** A5

## Context

Verified in `verify-T1.md` (PASS) and `verify-G1.md`:

- **Application layer:** [`apps/ingest-go/internal/server/server.go`](../../apps/ingest-go/internal/server/server.go#L329-L388) checks `isReplay(r.Header)` (`X-Jammy-Replay-*` prefix). Only replay requests undergo header validation (`replayHeaders`, [`server.go`](../../apps/ingest-go/internal/server/server.go#L340-L357)) and HMAC signature verification (`signed.VerifyReplay`, [`server.go`](../../apps/ingest-go/internal/server/server.go#L380-L388)). Normal (non-replay) `POST /v1/batches` requests have no application-level authentication.
- **Infrastructure exposure (from `verify-T1.md`, owned elsewhere):**
  - The Kubernetes `NetworkPolicy` (`jammy-platform-ingress`) allows ingress to port `http` (`8080`) with an empty `from` selector, permitting traffic from any source.
  - `NodePort` services expose ingest (`31801`/`31802` on Site A, `31801` on Site B), with no Kubernetes `Ingress` resources configured.
  - Bare-metal hosts (`jammy-a1`, `jammy-b2`) run `tailscaled` advertising subnet routes (`NoSNAT: true`), making `POST /v1/batches` directly reachable from any Tailnet peer via `<node-ip>:<nodeport>`.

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

- **Security:** While `POST /v1/batches` has no application authentication and `NetworkPolicy` has no `from` restriction, any host on the Tailnet or cluster network can submit batches directly to ingest.
- **Compatibility:** Enabling mandatory app-level authentication on `POST /v1/batches` requires key distribution and signing support across all senders (gateways, load generators, E2E tests).

## UI Impact

- `ADR-0005` is a release gate for the `operator-dashboard` and `portal-web` UI work.
- `POST /v1/batches` is an ingestion endpoint rather than a browser UI route, so there is no direct login flow impact. However, if `ingest-go` begins rejecting unauthenticated requests (`401`), operator-facing health/ingestion status views and any UI-triggered test/diagnostic batch tools must handle auth configuration and `401` responses.

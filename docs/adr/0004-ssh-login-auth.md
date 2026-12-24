# ADR-0004: `ssh-login` Cookie-to-BasicAuth Proxy

- **Status:** Accepted (2026-12-24)
- **Date:** 2026-12-15
- **Plan Reference:** D4 (`Final-Project` `feat/backend-platform`, `docs/superpowers/plans/2026-12-15-backend-improvement.md`)

## Context

[`apps/ssh-login/main.go`](../../apps/ssh-login/main.go#L22-L24) defines constants for a local HTTP reverse proxy (defaulting to `127.0.0.1:18081` for `operator-dashboard` and `127.0.0.1:18082` for `portal-web`, [`main.go`](../../apps/ssh-login/main.go#L297-L304)) intended for SSH-tunneled browser access:

- On form login (`POST /__ssh_login` dispatched at [`main.go`](../../apps/ssh-login/main.go#L127-L132), handled by `signIn` at [`main.go`](../../apps/ssh-login/main.go#L161-L201)), it validates `username` and `password` by sending an HTTP Basic Auth request to the upstream root `/` ([`main.go`](../../apps/ssh-login/main.go#L172-L179)).
- On success, it issues an `HttpOnly`, `SameSite=Strict` session cookie (`sessionTTL = 30m`, `maxSessions = 256`, [`main.go`](../../apps/ssh-login/main.go#L23-L24)) and stores the plaintext `user` and `password` in an in-memory `sessions` map ([`main.go`](../../apps/ssh-login/main.go#L48-L51), [`main.go`](../../apps/ssh-login/main.go#L59), [`main.go`](../../apps/ssh-login/main.go#L243)).
- On subsequent requests, `ssh-login` looks up the cookie, attaches `r.SetBasicAuth(account.user, account.password)`, and proxies to the upstream ([`main.go`](../../apps/ssh-login/main.go#L140-L151)).
- Non-safe HTTP methods require a matching `Origin` header (`http://<r.Host>`, [`main.go`](../../apps/ssh-login/main.go#L119-L126)), and `Host` is restricted to `localhost` or `127.0.0.1` ([`main.go`](../../apps/ssh-login/main.go#L102-L118)).

## Options

### Option 1: Keep `ssh-login` cookie-to-BasicAuth proxy for SSH tunnel access

- Retain `ssh-login` as a localhost-only bridge so `operator-dashboard` and `portal-web` only need Basic Auth while browsers get cookie-based sessions over SSH tunnels.

### Option 2: Replace with ingress / OIDC authentication

- Terminate authentication at an ingress or identity-aware proxy (e.g., OIDC), removing `ssh-login` and eliminating in-memory plaintext password storage.

### Option 3: Native session/token authentication in `operator-dashboard` and `portal-web`

- Implement session cookies or signed tokens directly in `operator-dashboard` and `portal-web` so Basic Auth credentials are not held in proxy memory.

## Decision

`operator-dashboard` and `portal-web` have their own login page and a signed session cookie. The rules are in [`07-portal-web.md`](../design/rust/07-portal-web.md), section "로그인".

- Basic Auth stays, so `ssh-login`, `curl`, and existing checks keep working.
- `ssh-login` is no longer needed for a browser. A plain SSH tunnel to the service is enough.

## Consequences

- **Security:** Storing plaintext passwords in `ssh-login` memory and replaying Basic Auth headers on every proxied request increases credential exposure in process memory and requires `ssh-login` to run on trusted localhost tunnels.
- **Operability:** `ssh-login` keeps upstream services simple (Basic Auth only) without requiring OIDC or ingress infrastructure, but limits access to single-instance in-memory sessions (lost on restart, max 256 sessions).

## UI Impact

- `ADR-0004` is a release gate for the `operator-dashboard` and `portal-web` UI work.
- Any move away from `ssh-login` or Basic Auth affects browser login/logout UX, `401`/`403` error handling, session expiration behavior, and `Origin`/CSRF expectations ([`apps/ssh-login/main.go`](../../apps/ssh-login/main.go#L119-L126)).
- Until a replacement is decided, UI changes must remain compatible with both direct Basic Auth and the `ssh-login` `/__ssh_login` cookie proxy.

# Task 7 Part R Step 1 — stack check and test patch

- Date: 2026-12-05
- Image tag: `0.1.0-d99918f`
- Dockerfile fix commit: `d99918fd159b5e3df92661b816f4e9d1a539703b`
- Step 1 code commit: `bdc92cce2da8e38b41598397b17d1fa5c7b40932`
- Raw log: `ops/evidence/2026-12-05/task-07/raw/r-step-1.log`

## Commands and result

- Built the local compose images for the head tag. The first plantsim build exposed that `tools/plantsim/Dockerfile` omitted `state.go`; after the lead-approved fix, rebuilt plantsim from the repository Dockerfile and retagged the other seven local images to the same tag.
- `make up-split APPS=1` exited 0. `docker compose --project-directory deploy/compose --profile split ps` showed the services up. The stack was torn down immediately with `docker compose --project-directory deploy/compose --profile '*' down` (exit 0).
- Extracted the Part R Step 1 diff from `task-07.md` with Python, applied it with `git apply --index`, and ran `git diff --cached --check` successfully.
- Committed the test patch as `test(e2e): cover write fence and SQS drain across site switch`.

No e2e tests were run in Step 1. The compose command created a local HMAC key config for the later e2e steps; it was not staged or recorded here.

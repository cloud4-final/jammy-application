# Task 10 Step 2 — site-a JetStream R3 values

## Commands

```bash
helm unittest deploy/helm/jammy-platform -f 'tests/site_a_jetstream_test.yaml'
make helm-test
helm lint --strict deploy/helm/jammy-platform -f deploy/helm/site-values/site-a.yaml --set-string global.image.tag=0.1.0-1234567 --set-string global.s3.endpoint=https://s3.test.invalid
helm template jammy-platform deploy/helm/jammy-platform --namespace jammy -s templates/deployment-ingest.yaml -f deploy/helm/site-values/site-a.yaml --set-string global.image.tag=0.1.0-1234567 --set-string global.s3.endpoint=https://s3.test.invalid | grep -E 'name: (JS_|QUARANTINE_|NATS_DONT_RANDOMIZE)' -A1 | grep -E 'name|value' | paste - - | sed -E 's/^[[:space:]]*- name: ([A-Z_]+)[[:space:]]+value: (.*)$/\1 \2/' | sort | uniq -c
git diff --stat origin/ha-dr/integration -- . ':!ops/evidence'
```

## Output summary

- Focused unittest passed: 1 test.
- `make helm-test` passed: 18 suites and 109 tests; mvp and split schema validation each reported `Invalid: 0, Errors: 0`.
- Strict Helm lint passed: 1 chart linted, 0 failed.
- Rendered env output matched all seven expected values, each with count 2: `JS_MAX_AGE "6h"`, `JS_MAX_BYTES "5GiB"`, `JS_REPLICAS "3"`, `NATS_DONT_RANDOMIZE "true"`, `QUARANTINE_MAX_AGE "168h"`, `QUARANTINE_MAX_BYTES "1GiB"`, and `QUARANTINE_REPLICAS "3"`.
- Diff stat contained only `deploy/helm/site-values/site-a.yaml` and `deploy/helm/jammy-platform/tests/site_a_jetstream_test.yaml` outside evidence.

## Raw logs

- `/tmp/task-10-step-2/helm-unittest.log`
- `/tmp/task-10-step-2/make-helm-test.log`
- `/tmp/task-10-step-2/helm-lint.log`
- `/tmp/task-10-step-2/render-env.log`

## Step commit

- `fa9cae1a9e9ef4122c7d93453618816bf307b2e6` — `fix(helm): align site-a JetStream values with live R3 streams`

## Live changes

- none

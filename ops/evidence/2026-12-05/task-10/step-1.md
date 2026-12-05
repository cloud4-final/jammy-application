# Task 10 Step 1 — failing site-a JetStream test

## Commands

```bash
export PATH="$HOME/.cache/jammy-tools:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$PATH" HELM_PLUGINS="$HOME/.cache/jammy-tools/plugins"
helm unittest deploy/helm/jammy-platform -f 'tests/site_a_jetstream_test.yaml'
make helm-test
```

## Output summary

- `helm unittest`: expected failure at `asserts[3]`; expected `JS_REPLICAS: "3"`, rendered `"1"`.
- `make helm-test`: expected nonzero; 1 failed suite and 17 passed suites, with 1 failed test and 108 passed tests. The only failure was the new site-a test.

## Raw logs

- `/tmp/task-10-step-1/helm-unittest.log`
- `/tmp/task-10-step-1/make-helm-test.log`

## Step commit

- `da5f45220357ee6975693a7c0ad11c1942b7864f` — `test(helm): expect site-a JetStream R3 and live stream limits`

## Live changes

- none

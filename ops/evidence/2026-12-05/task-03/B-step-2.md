## Commands

Focused characterization test, first attempt:

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
go test -race ./apps/processor-go/ -run '^TestResendAfterDedupWindowStoresOnce$' -count=1 >ops/evidence/2026-12-05/task-03/logs/B-step-2-1.log 2>&1
test_rc=$?
echo "exit=$test_rc" | tee -a ops/evidence/2026-12-05/task-03/logs/B-step-2-1.log
exit "$test_rc"
```

Focused characterization test, retry:

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
go test -race ./apps/processor-go/ -run '^TestResendAfterDedupWindowStoresOnce$' -count=1 >ops/evidence/2026-12-05/task-03/logs/B-step-2-2.log 2>&1
test_rc=$?
echo "exit=$test_rc" | tee -a ops/evidence/2026-12-05/task-03/logs/B-step-2-2.log
exit "$test_rc"
```

Broader planned verification:

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
go test -race ./apps/ingest-go/... ./apps/processor-go/... ./apps/instruction-api/... >ops/evidence/2026-12-05/task-03/logs/B-step-2-3.log 2>&1
test_rc=$?
echo "exit=$test_rc" | tee -a ops/evidence/2026-12-05/task-03/logs/B-step-2-3.log
exit "$test_rc"
```

Coordinator-directed processor-wide rerun:

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
go test -race -count=1 ./apps/processor-go/... >ops/evidence/2026-12-05/task-03/logs/B-step-2-4.log 2>&1
test_rc=$?
echo "exit=$test_rc" | tee -a ops/evidence/2026-12-05/task-03/logs/B-step-2-4.log
exit "$test_rc"
```

## Output summary

- Focused attempt 1: FAIL, timed out waiting for PostgreSQL at `jetstream_test.go:194` (`exit=1`).
- Focused retry: PASS, `ok github.com/cloud4-final/jammy-application/apps/processor-go` (`exit=0`).
- Broader planned verification: FAIL only in unchanged `TestFencedProcessorWaitsToPullAndRecovers`, timed out waiting for PostgreSQL at `jetstream_test.go:61`; ingest and instruction-api packages passed (`exit=1`).
- Coordinator-directed processor-wide rerun: all processor packages reported `ok` (`exit=0`).

## Raw logs

- `ops/evidence/2026-12-05/task-03/logs/B-step-2-1.log`
- `ops/evidence/2026-12-05/task-03/logs/B-step-2-2.log`
- `ops/evidence/2026-12-05/task-03/logs/B-step-2-3.log`
- `ops/evidence/2026-12-05/task-03/logs/B-step-2-4.log`

## Commit

`9bcb8fc`

## Live state changed

none

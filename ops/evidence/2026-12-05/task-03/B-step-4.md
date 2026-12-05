## Commands

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
go test -race ./apps/ingest-go/... ./apps/processor-go/... ./apps/instruction-api/... >ops/evidence/2026-12-05/task-03/logs/B-step-4-1.log 2>&1
test_rc=$?
echo "exit=$test_rc" | tee -a ops/evidence/2026-12-05/task-03/logs/B-step-4-1.log
exit "$test_rc"
```

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
golangci-lint run ./... >ops/evidence/2026-12-05/task-03/logs/B-step-4-2.log 2>&1
lint_rc=$?
echo "exit=$lint_rc" | tee -a ops/evidence/2026-12-05/task-03/logs/B-step-4-2.log
exit "$lint_rc"
```

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
make contracts-check >ops/evidence/2026-12-05/task-03/logs/B-step-4-3.log 2>&1
contracts_rc=$?
echo "exit=$contracts_rc" | tee -a ops/evidence/2026-12-05/task-03/logs/B-step-4-3.log
exit "$contracts_rc"
```

## Output summary

- The ingest, processor, and instruction-api packages all reported `ok` or `[no test files]` (`exit=0`).
- `golangci-lint run ./...` reported `0 issues.` (`exit=0`).
- `make contracts-check` exited 0 with no redocly error lines; redocly reported two non-fatal `info-license` warnings.

## Raw logs

- `ops/evidence/2026-12-05/task-03/logs/B-step-4-1.log`
- `ops/evidence/2026-12-05/task-03/logs/B-step-4-2.log`
- `ops/evidence/2026-12-05/task-03/logs/B-step-4-3.log`

## Commit

`0cac92c`

## Live state changed

none

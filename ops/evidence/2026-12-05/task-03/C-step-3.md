## Commands

- export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && gofmt -l apps/instruction-api/internal/hmacauth/auth.go
- export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && gofmt -l apps/instruction-api/internal/api/api.go
- export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && gofmt -l apps/instruction-api/internal/repo/repo.go
- export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && gofmt -l apps/instruction-api/internal/repo/repo_test.go
- export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && gofmt -l apps/instruction-api/internal/api/api_test.go
- export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && gofmt -l apps/instruction-api/main_test.go
- Check each migration file's last byte is newline with tail, od, and tr.
- export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && make migrations-check
- export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && gofmt -l apps/instruction-api/
- export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH && go test -race ./apps/instruction-api/... -count=1

## Output summary

- PASS: per-file gofmt checks printed no paths; exit=0. The repo_test.go and api_test.go checks were rerun with the full required PATH after an initial shortened PATH export.
- PASS: both migration files end with one newline; exit=0.
- PASS: make migrations-check completed migrate up, migrate down -all, and migrate up; migration 8/u instruction_idempotency_key appeared in both up runs; exit=0.
- PASS: gofmt -l apps/instruction-api/ printed no paths; exit=0.
- PASS: go test -race ./apps/instruction-api/... -count=1 passed all five packages; exit=0.

## Raw logs

- ops/evidence/2026-12-05/task-03/logs/C-step-3-1.log
- ops/evidence/2026-12-05/task-03/logs/C-step-3-2.log
- ops/evidence/2026-12-05/task-03/logs/C-step-3-3.log
- ops/evidence/2026-12-05/task-03/logs/C-step-3-4.log
- ops/evidence/2026-12-05/task-03/logs/C-step-3-5.log
- ops/evidence/2026-12-05/task-03/logs/C-step-3-6.log
- ops/evidence/2026-12-05/task-03/logs/C-step-3-7.log
- ops/evidence/2026-12-05/task-03/logs/C-step-3-8.log
- ops/evidence/2026-12-05/task-03/logs/C-step-3-9.log
- ops/evidence/2026-12-05/task-03/logs/C-step-3-10.log

## Commit

472e5da

## Live state changed

none

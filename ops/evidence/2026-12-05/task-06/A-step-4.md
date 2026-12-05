## Commands

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
go test -race ./libs/go/natsx/... ./apps/ingest-go/... >ops/evidence/2026-12-05/task-06/logs/A-step-4-1.log 2>&1; echo "exit=$?" | tee -a ops/evidence/2026-12-05/task-06/logs/A-step-4-1.log
```

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
go test -race ./apps/processor-go/... ./apps/archiver-go/... ./apps/dispatcher/... ./apps/evt-relay/... -count=1 >ops/evidence/2026-12-05/task-06/logs/A-step-4-2.log 2>&1; echo "exit=$?" | tee -a ops/evidence/2026-12-05/task-06/logs/A-step-4-2.log
```

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
golangci-lint run ./... >ops/evidence/2026-12-05/task-06/logs/A-step-4-3.log 2>&1; echo "exit=$?" | tee -a ops/evidence/2026-12-05/task-06/logs/A-step-4-3.log
```

## Output summary

- Command 1:

  ```text
  ok   github.com/cloud4-final/jammy-application/libs/go/natsx 1.421s
  ok   github.com/cloud4-final/jammy-application/apps/ingest-go 6.026s
  ok   github.com/cloud4-final/jammy-application/apps/ingest-go/internal/server 150.286s
  ?    github.com/cloud4-final/jammy-application/apps/ingest-go/internal/sinkdb [no test files]
  ok   github.com/cloud4-final/jammy-application/apps/ingest-go/internal/sinkjs (cached)
  exit=0
  ```

- Command 2:

  ```text
  ok   github.com/cloud4-final/jammy-application/apps/processor-go 56.310s
  ok   github.com/cloud4-final/jammy-application/apps/processor-go/internal/aggregate 1.507s
  ok   github.com/cloud4-final/jammy-application/apps/processor-go/internal/anomaly 2.626s
  ok   github.com/cloud4-final/jammy-application/apps/processor-go/internal/sourcedb 38.681s
  ok   github.com/cloud4-final/jammy-application/apps/processor-go/internal/sourcejs 64.471s
  ok   github.com/cloud4-final/jammy-application/apps/processor-go/internal/state 3.286s
  ok   github.com/cloud4-final/jammy-application/apps/archiver-go 87.956s
  ok   github.com/cloud4-final/jammy-application/apps/archiver-go/internal/exportdb 2.527s
  ok   github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq 3.352s
  ok   github.com/cloud4-final/jammy-application/apps/archiver-go/internal/ratelimit 8.247s
  ok   github.com/cloud4-final/jammy-application/apps/archiver-go/internal/seal 2.214s
  ok   github.com/cloud4-final/jammy-application/apps/archiver-go/internal/sourcejs 10.596s
  ok   github.com/cloud4-final/jammy-application/apps/dispatcher 58.771s
  ok   github.com/cloud4-final/jammy-application/apps/dispatcher/internal/allocate 1.931s
  ok   github.com/cloud4-final/jammy-application/apps/dispatcher/internal/compliance 33.651s
  ok   github.com/cloud4-final/jammy-application/apps/dispatcher/internal/controlevents 63.421s
  ok   github.com/cloud4-final/jammy-application/apps/dispatcher/internal/dispatch 78.122s
  ok   github.com/cloud4-final/jammy-application/apps/dispatcher/internal/instruction 1.787s
  ok   github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader 23.850s
  ok   github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease 3.778s
  ?    github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease/leasetest [no test files]
  ok   github.com/cloud4-final/jammy-application/apps/dispatcher/internal/ranking 33.003s
  ok   github.com/cloud4-final/jammy-application/apps/dispatcher/internal/sqsdrain 23.424s
  ?    github.com/cloud4-final/jammy-application/apps/dispatcher/internal/testdb [no test files]
  ok   github.com/cloud4-final/jammy-application/apps/evt-relay 1.688s
  ?    github.com/cloud4-final/jammy-application/apps/evt-relay/internal/cursor [no test files]
  ok   github.com/cloud4-final/jammy-application/apps/evt-relay/internal/envelope 2.645s
  ?    github.com/cloud4-final/jammy-application/apps/evt-relay/internal/publish [no test files]
  ok   github.com/cloud4-final/jammy-application/apps/evt-relay/internal/relay 2.197s
  ?    github.com/cloud4-final/jammy-application/apps/evt-relay/internal/source [no test files]
  ok   github.com/cloud4-final/jammy-application/apps/evt-relay/internal/tables 1.435s
  exit=0
  ```

- Command 3: `0 issues.`; `exit=0`.

## Raw logs

- `ops/evidence/2026-12-05/task-06/logs/A-step-4-1.log`
- `ops/evidence/2026-12-05/task-06/logs/A-step-4-2.log`
- `ops/evidence/2026-12-05/task-06/logs/A-step-4-3.log`

## Commit

`dedc8cb`

## Live state changed

none

# Task 4 Gate fix evidence

Branch: `YangJunMan/t04-archiver`

Code commit: `64fa1872cfc09fc08105974b7402080917a22b0a` (`fix(archiver): keep staged-file IO errors transient`)

`commitStaged` no longer wraps an `*fs.PathError` from `ValidateFile` in `ErrInvalidParquet`. The test calls `commitStaged` directly, so no separate `wrapValidateError` helper was added.

Each shell exported this toolchain path:

```sh
export PATH=$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$HOME/.cache/jammy-tools:$PATH
```

## Results

- `go test -count=1 -run TestValidateIOErrorIsNotInvalidParquet ./apps/archiver-go/internal/pq/` with the fix temporarily removed: FAIL, as expected (the missing-file error was classed `invalid staged Parquet file`).
- `go test -race -count=1 ./apps/archiver-go/...`, first run: exit 1. `TestArchiveEndToEnd` failed in four subtests (`TestS3RowsEqualUniquePublished`: `rows=10000 unique=10000`; `TestSealWrittenAfterWatermark`: `NoSuchKey`; `TestLateEventGoesToRawLate`; `TestKill9MidFlushNoLossNoExtraKeys`: `process did not write Parquet before SIGKILL`). The package took 160 s while other test containers were running on the same Docker host. All other packages passed.
- Same command, rerun with the code unchanged after most of those containers were gone: exit 0, all six packages passed (root package 28.6 s). The cause of the first failure was not diagnosed; host load is a likely but unproven explanation.
- `golangci-lint run ./apps/archiver-go/...`: exit 0, `0 issues.`
- `gofmt -l apps/archiver-go`: exit 0, no output.

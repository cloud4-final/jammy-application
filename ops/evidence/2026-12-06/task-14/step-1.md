# Task 14 step 1 evidence

Commands and final output lines from this checkout:

- Initial `bash ops/dataflow/test-assets.sh` attempt while authoring the harness: exit 125; `docker: invalid reference format`. The script line continuations were corrected before continuing.
- `bash ops/dataflow/test-assets.sh` with the harness present and SQL not yet added: exit 1; `ops/dataflow/test-assets.sh: line 25: ops/dataflow/assets-test-plants.sql: No such file or directory` (expected fail-first result).
- `bash ops/dataflow/test-assets.sh` after adding the SQL files on the original base: exit 0; `OK assets insert/idempotent/revert`.
- `bash ops/tests/test_redact.sh`: exit 127; `bash: ops/tests/test_redact.sh: No such file or directory`. No `*redact*` file exists in this checkout.
- After rebasing onto `origin/ha-dr/integration`, the first `bash ops/dataflow/test-assets.sh` attempt ran concurrently with the library regression check and exited 2; PostgreSQL reported `FATAL: the database system is shutting down` during migration.
- `bash ops/baseline/tests/test_lib.sh`: exit 0; final line `PASS apply_exceptions without a file passes input through`.
- A serial rerun of `bash ops/dataflow/test-assets.sh` after the transient failure: exit 0; `OK assets insert/idempotent/revert`.
- Temporary container cleanup check: `t14-pg removed`.
- Port cleanup check: `port 5433 is free`.

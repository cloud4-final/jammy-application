# ops/dataflow

Test plants for the Task 14 data-flow test (`plant-test-01..03`, tenant `tenant-test`, 20 kW each).

- Apply: `ssh db-main 'sudo -n -u postgres psql -d jammy -v ON_ERROR_STOP=1 -f /tmp/assets-test-plants.sql'`
- Revert: same command with `assets-test-plants-revert.sql`. It removes the three assets, their `curtailment_ranking` rows and their `latest_state` rows. It keeps instructions, commands and compliance rows.
- Rehearse before live: `bash ops/dataflow/test-assets.sh` (throwaway PostgreSQL on port 5433, needs Docker; aborts if 5433 is in use).
- `pv-smoke-01` stays in `jammy.assets`. It has no telemetry, so the dispatcher excludes it as `no_telemetry`.

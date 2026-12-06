# Task 8 Step 3
- Executed by / time (UTC start–end): yang / 2026-12-06T04:39:30Z–2026-12-06T09:45:53Z (s3-r5 verification complete)
- Commits: `8d5ba3837644fa04f91241d0a961e2b688db1592` (pre-takeover validator), `90f288a` (cluster convergence and handback artifact fixes), `79b4edc` (synchronous-mode revert fix), `db17212` and `a97145c` (Step 1 recovery and rebuild), `6a40f05` (rollback-failure evidence), `03f95af` (previous Step 3 evidence)

## Executed commands

The install command was repeated after each authorized rebuild/recovery:

```sh
ops/db/patroni/install.sh --port 5433
```

Production replication was checked read-only with the §8.2 query using `order by application_name`:

```sh
ssh db-main "sudo -u postgres psql -p 5432 -XAtc \"select string_agg(application_name||':'||sync_state, ',' order by application_name) from pg_stat_replication\""
```

The §8.4 writer/failover test used fresh IDs `s3-r1`, `s3-r2`, `s3-r3`, `s3-r4`, and `s3-r5`; no earlier run rows were deleted. After the attempt 3 systemd error, the kill command used the lead-approved status check:

```sh
ssh db-main 'date -u +%s.%N; sudo systemctl kill --kill-whom=all --signal=SIGKILL jammy-hadr-patroni-5433.service || true; systemctl show -p Result,ActiveState jammy-hadr-patroni-5433.service'
```

The detached runner for `s3-r3` did not survive the execution tool's process-group cleanup. The lead authorized `s3-r4` with Python `Popen(start_new_session=True)`; its script and launch record are `$RAW/step-3/s3-r4-run.sh` and `$RAW/step-3/s3-r4-run-launch.txt`. It uses `ssh -n` for SSH commands that do not read a pipe and has an EXIT trap that runs the db_main restart/rejoin procedure after a post-kill check failure.

After the `s3-r4` kill gate failed, the lead authorized the cgroup v2 `cgroup.kill` operation for a fresh run. The `s3-r5` runner and output are `$RAW/step-3/s3-r5-run.sh` and `$RAW/step-3/s3-r5-run.log`; it starts in a detached Python `Popen(start_new_session=True)` session, uses the exact cgroup kill line below, and only enables its rejoin EXIT trap after the kill gate passes:

```sh
ssh -n db-main 'date -u +%s.%N; CG=$(systemctl show -p ControlGroup --value jammy-hadr-patroni-5433.service); echo 1 | sudo tee /sys/fs/cgroup$CG/cgroup.kill >/dev/null; sleep 2; systemctl show -p Result,ActiveState jammy-hadr-patroni-5433.service'
```

## Attempt 1 and validator ruling

Attempt 1 stopped in `phase_bin`: Patroni validation ran before etcd started and while PostgreSQL held port 5433. It reported the three configured etcd endpoints as unreachable and `postgresql.listen *:5433` as already in use. The prescribed revert succeeded. Original logs are under `$RAW/step-3/*-attempt1.*`.

The lead authorized tolerating only the configured etcd client endpoint findings and the current run's PostgreSQL port finding. Commit `8d5ba38` implemented that rule with a stubbed Patroni test; the test was run red before the change and all §6 checks plus ShellCheck passed.

## Attempt 2 and §9 diagnostics

Attempt 2 emitted the expected `VALIDATE_EXPECTED` lines and reached takeover, then `install.sh` exited 4 because its one-shot cluster check observed db_a1 at TL 1 while db_a2 was streaming at TL 2. The prescribed revert exited 5 with `PGDATA_DIFFERS extra=[postgresql.conf.backup] missing=[]`. No writer failover test or kill was run. §9 diagnostics are recorded in `$RAW/step-3/rollback-failure-snapshot.txt` and `$RAW/step-3/rollback-failure-diagnostics.txt`; the snapshot exited 2 because db-a1 had no local 5433 socket.

The lead approved fixes to retry cluster convergence every 2 seconds for up to 60 seconds and to remove `postgresql.conf.backup` only when absent from `pgdata-before.txt`. Commit `90f288a` contains the fixes and tests.

## Authorized cleanup and Step 1 rebuild prerequisite

After attempt 2's failed revert, the lead authorized cleanup limited to the isolated 5433/5434 clusters and 5433 Patroni/etcd paths. `$RAW/step-3/recovery.log` records the service stops, runtime unmasking, 5433 unit cleanup, and `ops/db/isolated/destroy-5433.sh` returning `DESTROY_OK`. It also records the no-listener/no-temporary-cluster checks and the read-only production 5432 topology and synchronous setting checks. A later inspection found leftover temporary PostgreSQL configuration directories; commit `db17212` added the temp-cluster-only cleanup guard. Step 1 items 2–7 were then rebuilt and recorded in commit `a97145c`, so the Step 3 prerequisite is complete.

## Attempt 3 (`RUN=s3-r1`) and revert fix

The install passed and the read-only production 5432 query returned `db_a1:quorum,db_a2:quorum,db_b2:async`. The original kill command printed systemd 255's `Invalid argument` for auxiliary processes and returned non-zero, so the script stopped before a complete verification. The writer file contains 1,027 valid JSONL records; 827 `s3-r1` rows were present on isolated 5433. The primary had in fact stopped, so the prescribed revert first exited 4 because db_main was absent from the Patroni cluster. After the lead-approved restart, db_main rejoined streaming on TL 3 and the pg_rewind record showed success, but revert then exited 4 because db_main was not the synchronous standby. Commit `79b4edc` fixed this by disabling synchronous mode before switchover when needed; its regression checks and all §6/ShellCheck commands passed. The subsequent revert passed with `REVERT_OK port=5433`. Logs include `$RAW/step-3/s3-r1-kill-window.log`, `$RAW/step-3/s3-r1-stale-data-check.txt`, `$RAW/step-3/revert-after-kill-error-attempt3.log`, `$RAW/step-3/rejoin-after-kill-error-attempt3-rewind.txt`, `$RAW/step-3/revert-after-rejoin-attempt3.log`, and `$RAW/step-3/revert-after-sync-mode-fix.log`.

## Attempt 4 (`RUN=s3-r2`) and recovery

The install passed all expected checks, including `CLUSTER_OK leader=db_main sync=db_a2`; the production 5432 query matched. The amended kill driver reported `Result=signal`, `ActiveState=failed`, and `pg_lsclusters` showed 5433 down within 5 seconds. The tool session then ended before the plan's db_main restart/rejoin line, leaving 324 writer records (283 commits and 36 failures) and no verify summary. The prescribed revert exited 4 because db_main was absent. §9 diagnostics were captured at `$RAW/step-3/rollback-failure-snapshot-attempt4-revert.txt` (exit 2) and `$RAW/step-3/rollback-failure-diagnostics-attempt4-revert.txt` (all three status checks, Patroni list, and node log tails exited 0).

The lead authorized recovery. db_main restarted and rejoined streaming on TL 6 at poll 2; `$RAW/step-3/attempt4-rejoin.json` records the converged list. The subsequent revert passed with `REVERT_OK port=5433`; `$RAW/step-3/recovery-verify-after-attempt4-revert.txt` confirms production 5432, both 5433 standbys, and the 5434 receiver were healthy.

## Attempt 5 (`RUN=s3-r3`) aborted before kill

After the install passed, the first detached runner launch did not progress beyond `WRITER_STARTED`; file-only polling showed no pre-kill gate, kill, failover, or verify output. The writer log has 7 records and 3 commits. The lead confirmed that the tool process group killed the runner despite `nohup`. This run is recorded as aborted before kill in `$RAW/step-3/s3-r3-aborted-before-kill.txt`; preflight list `$RAW/step-3/s3-r4-preflight-list.json` confirmed db_main Leader and db_a1/db_a2 streaming. The run ID is retained and was not restarted.

### `s3-r3` §8.4 expected-versus-actual rows

| Check | Expected | Actual |
|---|---|---|
| `NEW_LEADER` | `db_a1` or `db_a2` at 40 seconds after kill | Not measured; kill did not run |
| `promotion_s` | At most 30 seconds | Not measured |
| `recovered` / `commit_loss` / `verify_exit` | `true` / `0` / `0` | Not measured; verify did not run |
| `new_primary` | New leader IP on port 5433 | Not measured |
| Rejoin list | db_main streaming on the leader timeline | Not run; preflight showed db_main Leader, db_a1/db_a2 streaming |
| Rewind record | pg_rewind result or explicit no-rewind record | Not run |
| B2 simulated follow | `streaming|<new leader IP>` within 60 seconds | Not run |
| B2 row counts | db-a2:5434 and new primary:5433 counts equal | Not run |

## Fresh retry (`RUN=s3-r4`) kill gate failed; revert passed

Preflight confirmed db_main Leader at TL 8 with both standbys streaming. The attempt 5 install passed all expected rows and the production 5432 query still matched. The lead authorized a detached Python session for `s3-r4`; its writer completed 2,396 records (2,347 commits and 41 failures). The SIGKILL command returned the auxiliary-process `Invalid argument` diagnostic, but `systemctl show` returned `Result=success`, `ActiveState=active`, so the required kill gate failed. The EXIT trap ran the db_main restart/rejoin command before exiting; all 60 list polls still showed db_main as Leader at TL 9, so no streaming rejoin or failover promotion was measured. The runner exited 1 before producing a failover list or verify summary. The prescribed revert then passed with `REVERT_OK port=5433`; `$RAW/step-3/post-revert-health-s3-r4.txt` confirms production 5432 was unchanged, db_a1/db_a2 were streaming on 5433, and db-a2's 5434 receiver was streaming from 10.11.11.1.

### `s3-r4` §8.4 expected-versus-actual rows

| Check | Expected | Actual |
|---|---|---|
| `NEW_LEADER` | `db_a1` or `db_a2` at 40 seconds after kill | Not measured; the kill gate failed |
| `promotion_s` | At most 30 seconds | Not measured |
| `recovered` / `commit_loss` / `verify_exit` | `true` / `0` / `0` | Not measured; verify did not run |
| `new_primary` | New leader IP on port 5433 | Not measured |
| Rejoin list | db_main streaming on the leader timeline | The EXIT trap ran the restart line, but all polls showed db_main remained Leader at TL 9 |
| Rewind record | pg_rewind result or explicit no-rewind record | Not produced |
| B2 simulated follow | `streaming|<new leader IP>` within 60 seconds | Not run |
| B2 row counts | db-a2:5434 and new primary:5433 counts equal | Not run |

## Fresh retry (`RUN=s3-r5`) passed under the cgroup v2 kill ruling

The install passed: each of the three nodes emitted `PREFLIGHT_OK`, `BIN_OK` (`patroni=4.1.5`, `etcd=3.7.4`), `UNITS_OK`, `CONFIG_OK`, and `TAKEOVER_OK`; the 12 `VALIDATE_EXPECTED` lines were limited to the configured pre-takeover etcd endpoints and port 5433. All three etcd health checks passed, `B2_APPLY_OK db-a2 sender=10.11.11.1` appeared, and `CLUSTER_OK leader=db_main sync=db_a2` appeared. The read-only production checks matched both before and after the run. The cgroup kill returned `Result=signal`, `ActiveState=failed`, and `KILL_RESULT_OK`; 5433 was down within five seconds. The failover list elected db_a2 on timeline 11. The writer completed 2,392 attempts with 2,219 commits; verification reported `recovered=true`, `commit_loss=0`, `verify_exit=0`, and script exit 0. db_main rejoined streaming on timeline 11 after a successful `pg_rewind`; db-a2:5434 followed the new leader for all 30 samples, and its row count matched the new primary.

### `s3-r5` §8.4 expected-versus-actual rows

| Check | Expected | Actual |
|---|---|---|
| Install and takeover | 3 each of PREFLIGHT/BIN/UNITS/CONFIG/TAKEOVER; 3 healthy etcd checks; B2 apply; `CLUSTER_OK` | PASS: counts were 3 each; etcd health passed 3 times; B2 sender was `10.11.11.1`; leader was `db_main`, sync standby `db_a2` |
| Production 5432 unchanged | `db_a1:quorum,db_a2:quorum,db_b2:async`; `ANY 1 (db_a1, db_a2)` | PASS before and after the run; values matched exactly |
| Primary kill gate | `Result=signal`, failed/inactive, 5433 down within 5 s | PASS: `Result=signal`, `ActiveState=failed`, `5433_down_within_5s=yes` |
| `NEW_LEADER` | `db_a1` or `db_a2` at 40 seconds after kill | PASS: `db_a2`, timeline 11 |
| `promotion_s` | At most 30 seconds | PASS: 17.605 seconds |
| `recovered` / `commit_loss` / `verify_exit` | `true` / `0` / `0` | PASS: `true` / `0` / `0`; script exit 0 |
| `new_primary` | New leader IP on port 5433 | PASS: `10.11.31.1:5433` |
| Rejoin list | db_main streaming on the leader timeline within 120 seconds | PASS: db_main streaming on timeline 11 with db_a2; rejoin confirmed 10 seconds after the restart command |
| Rewind record | pg_rewind result or explicit no-rewind record | PASS: pg_rewind from db_a2 exited 0 and completed |
| B2 simulated follow | `streaming|<new leader IP>` within 60 seconds | PASS: all 30 samples were `streaming|10.11.31.1` |
| B2 row counts | db-a2:5434 and new primary:5433 counts equal | PASS: `2219` and `2219` |
| Final cluster state | Healthy isolated Patroni cluster with both standbys streaming | PASS: db_a2 Leader TL 11; db_a1 Sync Standby streaming TL 11; db_main Replica streaming TL 11; db-a2:5434 receiver streaming from `10.11.31.1` |

Evidence for this retry is in `$RAW/step-3/install-before-s3-r5.log`, `$RAW/step-3/production-5432-before-s3-r5.txt`, `$RAW/step-3/production-5432-after-s3-r5.txt`, and the `$RAW/step-3/s3-r5-*` files. At the s3-r5 evidence snapshot, the sampler had recorded 483 samples with a minimum jammy-a2 `MemAvailable` of 10,132,712 kB and zero `ERR` lines. The required secret scan returned zero matching lines before this evidence update.

## Results

| Check | Expected | Actual | Source |
|---|---|---|---|
| Attempt 1 validator | Only configured pre-takeover findings tolerated after ruling | Failed before fix on etcd-unreachable and 5433-in-use findings; revert succeeded | `$RAW/step-3/install-attempt1.log`, `$RAW/step-3/revert-on-install-failure-attempt1.log` |
| Attempt 2 convergence and revert | `CLUSTER_OK`; `REVERT_OK` on failure | Install exit 4 on TL mismatch; revert exit 5 on `postgresql.conf.backup` | `$RAW/step-3/install.log`, `$RAW/step-3/revert-on-install-failure.log` |
| Attempt 2 §9 diagnostics | Snapshot, node status, Patroni list and log tails captured | Captured; snapshot exit 2 because db-a1 had no local 5433 socket | `$RAW/step-3/rollback-failure-snapshot.txt`, `$RAW/step-3/rollback-failure-diagnostics.txt` |
| Attempt 2 authorized cleanup | Temporary listeners, clusters, and 5433 Patroni paths removed | PASS at that checkpoint; `DESTROY_OK` and checks recorded before Step 1 rebuild | `$RAW/step-3/recovery.log` |
| Attempt 3 kill/verification | Accepted kill, promotion metrics, recovery and verification | systemd kill command non-zero; writer 1,027 records and 827 persisted rows; no complete verify summary | `$RAW/step-3/s3-r1-kill-window.log`, `$RAW/step-3/s3-r1-stale-data-check.txt` |
| Attempt 3 recovery/revert | db_main rejoined and `REVERT_OK` | Rejoin TL 3 succeeded; first two revert attempts exited 4; after `79b4edc`, revert passed | `$RAW/step-3/revert-after-kill-error-attempt3.log`, `$RAW/step-3/revert-after-rejoin-attempt3.log`, `$RAW/step-3/revert-after-sync-mode-fix.log` |
| `s3-r2` install and kill | Install expected rows; kill `Result=signal`, unit failed/inactive, 5433 down | Install passed; accepted kill and down check passed; writer session ended before restart/verify | `$RAW/step-3/install-attempt4.log`, `$RAW/step-3/s3-r2-kill.txt`, `$RAW/step-3/s3-r2-kill-check.txt`, `$RAW/step-3/s3-r2-writer.jsonl` |
| `s3-r2` revert/recovery | `REVERT_OK` after rejoin | Initial revert exit 4; §9 capture completed; db_main rejoined TL 6 at poll 2; revert then passed | `$RAW/step-3/revert-after-incomplete-writer-attempt4.log`, `$RAW/step-3/rollback-failure-snapshot-attempt4-revert.txt`, `$RAW/step-3/rollback-failure-diagnostics-attempt4-revert.txt`, `$RAW/step-3/attempt4-rejoin.json`, `$RAW/step-3/revert-after-attempt4-rejoin.log` |
| Attempt 5 install (before `s3-r3`) | 3 PREFLIGHT/BIN/UNITS/CONFIG results, 3 etcd health checks, 3 takeovers, B2 apply, and `CLUSTER_OK` | PASS: 3 PREFLIGHT_OK, BIN_OK, UNITS_OK, CONFIG_OK and TAKEOVER_OK; 3 etcd health results; `B2_APPLY_OK db-a2 sender=10.11.11.1`; `CLUSTER_OK leader=db_main sync=db_a2`; production 5432 string matched | `$RAW/step-3/install-attempt5.log`, `$RAW/step-3/production-5432-attempt5.txt` |
| `s3-r3` failure test | Reach kill, promotion, rejoin, and verify | Aborted before kill; 7 JSONL records, 3 commits; cluster stayed db_main Leader with both standbys streaming | `$RAW/step-3/s3-r3-run.log`, `$RAW/step-3/s3-r3-writer.jsonl`, `$RAW/step-3/s3-r3-aborted-before-kill.txt`, `$RAW/step-3/s3-r4-preflight-list.json` |
| `s3-r4` kill gate | `Result=signal`, failed/inactive, 5433 down within 5 seconds | `Result=success`, `ActiveState=active`; check failed and no failover list was produced | `$RAW/step-3/s3-r4-kill.txt`, `$RAW/step-3/s3-r4-kill-check.txt`, `$RAW/step-3/s3-r4-run.log` |
| `s3-r4` promotion/rejoin/verify | New leader db_a1/db_a2; promotion <=30 s; db_main streaming on leader TL; recovered=true, commit_loss=0, verify_exit=0 | Not measured: kill gate failed; trap restart/poll ran, but db_main remained Leader TL 9; no verify summary; script exit 1 | `$RAW/step-3/s3-r4-rejoin-poll.log`, `$RAW/step-3/s3-r4-script.exit`, `$RAW/step-3/s3-r4-writer.jsonl` |
| Final revert and 5433/5434 health | `REVERT_OK`; both 5433 standbys streaming and 5434 receiver streaming | PASS; production 5432 string remained `db_a1:quorum,db_a2:quorum,db_b2:async` | `$RAW/step-3/revert-after-s3-r4-failure.log`, `$RAW/step-3/post-revert-health-s3-r4.txt` |
| `s3-r5` install/failover/verification | Install expected rows; accepted kill; new leader; promotion <=30 s; recovered=true, commit_loss=0, verify_exit=0 | PASS: install counts 3 each, accepted cgroup kill, `NEW_LEADER=db_a2`, promotion 17.605 s, recovered=true, commit_loss=0, verify_exit=0 | `$RAW/step-3/install-before-s3-r5.log`, `$RAW/step-3/s3-r5-kill-check.txt`, `$RAW/step-3/s3-r5-summary.json` |
| `s3-r5` rejoin and B2 follow | db_main streaming on leader TL; rewind record; B2 streaming from leader; matching row counts | PASS: db_main rejoined TL 11 after pg_rewind exit 0; all 30 B2 samples followed `10.11.31.1`; counts 2219 and 2219 | `$RAW/step-3/s3-r5-list-rejoin.json`, `$RAW/step-3/s3-r5-rewind.txt`, `$RAW/step-3/s3-r5-b2sim.txt`, `$RAW/step-3/s3-r5-b2sim-rows.txt` |
| `s3-r5` final cluster and production state | Healthy isolated cluster; expected read-only 5432 topology and sync setting | PASS: db_a2 Leader and db_a1/db_main streaming on TL 11; 5434 receiver follows db_a2; production topology and `ANY 1 (db_a1, db_a2)` matched | `$RAW/step-3/s3-r5-list-final.json`, `$RAW/step-3/s3-r5-b2sim-final.txt`, `$RAW/step-3/production-5432-after-s3-r5.txt` |
| Memory guard | Fresh samples and no breach | 483 samples at the s3-r5 evidence snapshot; minimum 10,132,712 kB; zero `ERR` samples; lead guard showed no breach | `$RAW/step-1-rebuild/mem-jammy-a2.log`, `$RAW/../lead-guard/mem.log` |
| Raw-log secret scan | `grep -RIiE 'password=|secret|HMAC' "$RAW/step-3/"` returns zero lines | Zero matching lines before this evidence update | `$RAW/step-3/` |
| Regression checks for code fixes | §6 tests and ShellCheck | PASS: 11 Python tests, 8 writer tests, golangci-lint 0 issues, gofmt clean, Ruff clean, full `go test -race ./...` pass, and ShellCheck clean (as recorded for commits `8d5ba38`, `90f288a`, and `79b4edc`) | Code-fix commits and prior test records |

Earlier Step 3 regression tests and ShellCheck results are recorded with the code fixes above. The Step 1 rebuild prerequisite is complete (`a97145c`). Production port 5432 was queried read-only only; no production configuration or service was changed.

Validator empty-output follow-up: commit `859ebbb` rejects nonzero validator exits with empty or blank-only output, preserves exit 7, emits no `CONFIG_OK`, and reports no findings; all 17 Patroni Python tests, Go writer tests, ShellCheck for `ops/db`, and `git diff --check` passed.

## Changed operating state

The isolated Patroni/etcd lane was installed for the attempts. After the failed `s3-r4` kill gate, the prescribed revert removed the isolated Patroni control plane and restored the manual 5433 cluster. For the successful `s3-r5` attempt, Patroni/etcd remains installed and healthy for Step 4: db_a2 leads on TL 11, db_a1 and db_main stream on TL 11, and db-a2:5434 follows db_a2. Production 5432 retains its expected topology and synchronous setting. The local memory sampler PID 48354 remains running under the coordinator hold.

## Revert status

The `s3-r2` revert initially failed because db_main had not been restarted; lead-approved rejoin and retry succeeded. The `s3-r4` kill check failed, its built-in rejoin line ran, and the prescribed revert succeeded. The successful `s3-r5` run passed every §8.4 failover, commit, rejoin, and B2 follow check. No revert was run after `s3-r5`; Patroni/etcd and the healthy isolated cluster are intentionally left running for Step 4, which begins with revert.

# Task 8 Step 4
- Executed by / time (UTC start–end): yang / 2026-12-06T10:21:32Z–2026-12-06T10:45:34Z
- Commits: `8d5ba38` (pre-takeover validation), `90f288a` (cluster convergence/handback), `79b4edc` (synchronous-mode revert), `db17212` (temporary cluster cleanup), `a97145c` (Step 1 rebuild), `859ebbb` (validator empty-output handling), `94e7e5d` (Step 3 `s3-r5` evidence)

## Executed commands

The Step 4 sequence used `$RAW/step-4/`. The first revert and pg_hba revert were followed by a snapshot comparison and lag check:

```sh
ops/db/patroni/revert.sh --port 5433 2>&1 | tee $S/revert-1.log
ops/db/pg_hba/revert.sh --port 5433 2>&1 | tee $S/hba-revert-1.log
ops/db/snapshot.sh --port 5433 > $S/snap-after-1.txt
diff $RAW/step-1-rebuild/snap-base.txt $S/snap-after-1.txt && echo SNAP1_SAME
ssh db-main "sudo -u postgres psql -p 5433 -XAtc 'checkpoint' -c 'select pg_switch_wal()' >/dev/null; sleep 3; sudo -u postgres psql -p 5433 -XAtc \"select application_name, pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) from pg_stat_replication order by 1\"" > $S/lag-1.txt
```

The correct Step 1 comparison baseline is `$RAW/step-1-rebuild/snap-base.txt`, created after the authorized rebuild. A first comparison against the older `$RAW/step-1/snap-base.txt` was stale and showed three `postgresql.auto.conf` hash differences; the coordinator ruled that this was not a revert failure. The corrected comparison returned `SNAP1_SAME`. The earlier diff and §9 read-only diagnostics are retained in `$RAW/step-4/snap1-diff.txt` and `$RAW/step-4/rollback-failure-*`; five credential-bearing log lines were redacted from the local diagnostic copy, and the raw secret scan returned zero lines.

The repeated run applied pg_hba, reinstalled Patroni, checked production 5432 read-only, and ran the Step 3 failure-test block as `RUN=s4-r2` with `$S=$RAW/step-4`:

```sh
ops/db/pg_hba/apply.sh --port 5433
ops/db/patroni/install.sh --port 5433 2>&1 | tee $S/install-2.log
```

The writer/failover runner is `$RAW/step-4/s4-r2-run.sh`. It is adapted from the passing `s3-r5` detached runner, launched with Python `Popen(start_new_session=True)`, and checked alive after 20 seconds. It uses `ssh -n`, verifies the sampler and lead memory guard before the primary kill, and uses the lead-approved cgroup v2 kill:

```sh
ssh -n db-main 'date -u +%s.%N; CG=$(systemctl show -p ControlGroup --value jammy-hadr-patroni-5433.service); echo 1 | sudo tee /sys/fs/cgroup$CG/cgroup.kill >/dev/null; sleep 2; systemctl show -p Result,ActiveState jammy-hadr-patroni-5433.service'
```

After the failure test, the second revert and snapshot/lag checks were:

```sh
ops/db/patroni/revert.sh --port 5433 2>&1 | tee $S/revert-2.log
ops/db/pg_hba/revert.sh --port 5433 2>&1 | tee $S/hba-revert-2.log
ops/db/snapshot.sh --port 5433 > $S/snap-after-2.txt
diff $S/snap-after-1.txt $S/snap-after-2.txt && echo SNAP2_SAME
ssh db-main "sudo -u postgres psql -p 5433 -XAtc 'checkpoint' -c 'select pg_switch_wal()' >/dev/null; sleep 3; sudo -u postgres psql -p 5433 -XAtc \"select application_name, pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) from pg_stat_replication order by 1\"" > $S/lag-2.txt
```

## Results

| Check | Expected | Actual | Source |
|---|---|---|---|
| Install-2 | 3 each of PREFLIGHT/BIN/UNITS/CONFIG/TAKEOVER; 3 healthy etcd checks; B2 apply; `CLUSTER_OK` | PASS: each listed marker appeared 3 times; etcd healthy 3 times; `B2_APPLY_OK db-a2 sender=10.11.11.1`; `CLUSTER_OK leader=db_main sync=db_a2` | `$RAW/step-4/install-2.log` |
| pg_hba apply-2 | Applied on all three 5433 nodes | PASS: 3 `APPLIED` lines; BLOCKS=1 and BACKUP=yes on each node | `$RAW/step-4/hba-apply-2.log` |
| Production 5432 replication string | `db_a1:quorum,db_a2:quorum,db_b2:async` before and after | PASS: same string before Step 4, before repeat, after install-2, and after revert-2 | `$RAW/step-4/production-5432-before.txt`, `$RAW/step-4/production-5432-before-repeat.txt`, `$RAW/step-4/production-5432-after-install-2.txt`, `$RAW/step-4/production-5432-after.txt` |
| Revert-1 and hba revert-1 | `REVERT_OK`; 3 hba `REVERTED` lines | PASS: expected `REVERT_OK` string; 3 `REVERTED` lines | `$RAW/step-4/revert-1.log`, `$RAW/step-4/hba-revert-1.log` |
| `SNAP1_SAME` | Byte-identical to the rebuilt Step 1 baseline | PASS against `$RAW/step-1-rebuild/snap-base.txt`; the earlier comparison used the stale pre-rebuild baseline and was corrected per coordinator ruling | `$RAW/step-4/snap1-diff-rebuild.txt`, `$RAW/step-4/snap-after-1.txt` |
| Lag-1 | `db_a1|0`, `db_a2|0`, `db_b2|0` | PASS: all three values were zero | `$RAW/step-4/lag-1.txt`, `$RAW/step-4/lag-1-check.txt` |
| `s4-r2` kill gate | `Result=signal`, failed/inactive, 5433 down within 5 seconds | PASS: `Result=signal`, `ActiveState=failed`, `5433_down_within_5s=yes` | `$RAW/step-4/s4-r2-kill.txt`, `$RAW/step-4/s4-r2-kill-check.txt` |
| `NEW_LEADER` | `db_a1` or `db_a2` at 40 seconds after kill | PASS: `db_a2`, timeline 14 | `$RAW/step-4/s4-r2-list-failover.json`, `$RAW/step-4/s4-r2-run.log` |
| `promotion_s` | At most 30 seconds | PASS: 18.902 seconds | `$RAW/step-4/s4-r2-summary.json` |
| `recovered` / `commit_loss` / `verify_exit` | `true` / `0` / `0` | PASS: `true` / `0` / `0`; writer and runner exit 0 | `$RAW/step-4/s4-r2-summary.json`, `$RAW/step-4/s4-r2-writer-exit.txt`, `$RAW/step-4/s4-r2-script.exit` |
| `new_primary` | New leader IP on port 5433 | PASS: `10.11.31.1:5433` | `$RAW/step-4/s4-r2-summary.json` |
| Rejoin | db_main streaming on leader timeline within 120 seconds | PASS: db_main streaming on timeline 14; confirmed on poll 2 | `$RAW/step-4/s4-r2-list-rejoin.json`, `$RAW/step-4/s4-r2-rejoin-poll.log` |
| Rewind | A pg_rewind result or explicit no-rewind record | PASS: pg_rewind from db_a2 exited 0 and completed | `$RAW/step-4/s4-r2-rewind.txt` |
| B2 simulated follow | `streaming|<new leader IP>` within 60 seconds | PASS: all 30 samples were `streaming|10.11.31.1` | `$RAW/step-4/s4-r2-b2sim.txt` |
| B2 row counts | db-a2:5434 and new primary:5433 counts equal | PASS: `2212` and `2212` | `$RAW/step-4/s4-r2-b2sim-rows.txt` |
| Revert-2 and hba revert-2 | `REVERT_OK`; 3 hba `REVERTED` lines | PASS: `REVERT_OK port=5433 sync='ANY 1 (db_a1, db_a2)' replication=db_a1:streaming:quorum,db_a2:streaming:quorum,db_b2:streaming:async`; 3 `REVERTED` lines | `$RAW/step-4/revert-2.log`, `$RAW/step-4/hba-revert-2.log` |
| `SNAP2_SAME` | Byte-identical to snap-after-1 | PASS | `$RAW/step-4/snap2-diff.txt`, `$RAW/step-4/snap-after-1.txt`, `$RAW/step-4/snap-after-2.txt` |
| Lag-2 | `db_a1|0`, `db_a2|0`, `db_b2|0` | PASS: all three values were zero | `$RAW/step-4/lag-2.txt`, `$RAW/step-4/lag-2-check.txt` |
| Production 5432 final state | Replication string unchanged | PASS: `db_a1:quorum,db_a2:quorum,db_b2:async`; `synchronous_standby_names=ANY 1 (db_a1, db_a2)` | `$RAW/step-4/production-5432-after.txt` |
| Memory guard | Sampler running; jammy-a2 ≥307200 kB; DB nodes ≥1048576 kB | PASS: sampler PID 48354 remained active; 47 Step 4 samples, minimum 11,575,196 kB, zero sampler errors; lead guard stayed above thresholds | `$RAW/step-4/guard-before-revert1.txt`, `$RAW/step-4/guard-before-install-2.txt`, `$RAW/step-4/guard-after-install-2.txt`, `$RAW/step-4/s4-r2-guard-before-kill.txt`, `$RAW/step-4/guard-before-revert-2.txt`, `$RAW/step-1-rebuild/mem-jammy-a2.log`, `$RAW/../lead-guard/mem.log` |
| Raw-log secret scan | `grep -RIiE 'password=|secret|HMAC' $RAW/step-4/` returns zero lines | PASS: zero matching lines after redacting the local rollback diagnostic copy | `$RAW/step-4/` |

### Side-by-side failover values

| Check | `s3-r5` | `s4-r2` | Expected / result |
|---|---|---|---|
| New leader | db_a2 | db_a2 | db_a1 or db_a2; both pass |
| Promotion | 17.605 s | 18.902 s | ≤30 s; both pass |
| Recovered / commit loss / verify exit | true / 0 / 0 | true / 0 / 0 | All expected values; both pass |
| New primary | 10.11.31.1:5433 | 10.11.31.1:5433 | Leader IP:5433; both pass |
| db_main rejoin | streaming TL 11 | streaming TL 14 | Streaming on leader TL; both pass |
| Rewind | pg_rewind exit 0 | pg_rewind exit 0 | Recorded successful rewind; both pass |
| B2 follow | 30 samples streaming from 10.11.31.1 | 30 samples streaming from 10.11.31.1 | New leader followed; both pass |
| B2 row counts | 2219 / 2219 | 2212 / 2212 | Equal counts per run; both pass |

## Changed operating state

Step 4 ran two install/failure/revert cycles on the isolated 5433 lane and restored its manual streaming configuration both times. The final snapshot matches the first post-revert snapshot, lag is zero on db_a1, db_a2, and db_b2, and production 5432 is unchanged. The isolated lane remains in the post-revert-2 state for Step 9; sampler PID 48354 remains active.

## Revert status

PASS: revert-1 and revert-2 each ended with the expected `REVERT_OK` line; both pg_hba reverts reported `REVERTED` on all three nodes; `SNAP1_SAME`, `SNAP2_SAME`, lag-1 zero, and lag-2 zero all passed. The initial stale-baseline comparison and the coordinator's corrected-baseline ruling are recorded above and in the retained rollback-failure files.

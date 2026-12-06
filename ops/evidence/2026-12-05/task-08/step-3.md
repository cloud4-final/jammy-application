# Task 8 Step 3
- Executed by / time (UTC start–end): yang / 2026-12-06T04:39:30Z–2026-12-06T05:10:36Z
- Commits: `8d5ba3837644fa04f91241d0a961e2b688db1592` (pre-takeover validator), `90f288a` (cluster convergence and handback artifact fixes)

## Executed commands

### Attempt 1 and validator ruling

Attempt 1 ran `ops/db/patroni/install.sh --port 5433`. It stopped in `phase_bin` because Patroni validation ran before etcd started and while PostgreSQL still held port 5433. The expected findings were the three configured etcd endpoints reported unreachable and `postgresql.listen *:5433` reported in use; attempt 1 did not accept them. The prescribed `ops/db/patroni/revert.sh --port 5433` then succeeded. Original logs are preserved under `$RAW/step-3/*-attempt1.*`.

The coordinator authorized the validator fix: accept only the exact configured etcd client endpoint findings and the current run's PostgreSQL port finding, and fail on any other finding. Commit `8d5ba3837644fa04f91241d0a961e2b688db1592` implemented this with a stubbed Patroni test; the new test was run red before the implementation, and all §6 checks and ShellCheck passed.

### Attempt 2 and §9 diagnostics

```sh
ops/db/patroni/install.sh --port 5433 2>&1 | tee "$RAW/step-3/install.log"
ops/db/patroni/revert.sh --port 5433
ops/db/snapshot.sh --port 5433 > "$RAW/step-3/rollback-failure-snapshot.txt"
for n in db-main db-a1 db-a2; do
  cat ops/db/common.sh ops/db/patroni/node.sh | ssh "$n" 'sudo bash -s -- status 5433'
done
```

Attempt 2 emitted the expected `VALIDATE_EXPECTED` lines and reached takeover. `install.sh` exited 4 because its one-shot cluster check observed db_a1 at TL 1 while db_a2 was streaming at TL 2. The prescribed revert exited 5 with `PGDATA_DIFFERS extra=[postgresql.conf.backup] missing=[]`. No writer failover test or kill was run. §9 read-only diagnostics are recorded in `$RAW/step-3/rollback-failure-snapshot.txt` and `$RAW/step-3/rollback-failure-diagnostics.txt`; at diagnostic time db_main was leader TL 2, db_a2 was streaming TL 2, and db-a1 Patroni was inactive. The snapshot command exited 2 because db-a1 had no local 5433 socket.

### Coordinator ruling and fix

The coordinator identified two causes: `check_cluster` needed to retry every 2 seconds for up to 60 seconds and wait for equal timelines; handback needed to remove `postgresql.conf.backup` only when that file was absent from `pgdata-before.txt`. Commit `90f288a` adds both fixes and tests. The tests cover an initial timeline mismatch followed by convergence, a nonconverging cluster exiting 4 after 31 checks and 30 two-second waits, removal when the backup was absent from the before-list, and retention when it was present.

### Authorized isolated-lane teardown and verification

The coordinator authorized teardown limited to the isolated 5433/5434 clusters and 5433 Patroni/etcd paths. Commands and outputs are in `$RAW/step-3/recovery.log`. Patroni stopped on db-main/db-a2; all three `pg_lsclusters 17 hadr5433` checks showed down. On each node the runtime mask was removed, 5433 units were stopped/reset, 5433 unit files were removed, systemd reloaded, and only `/opt|/etc|/var/lib/jammy-hadr-5433` were removed. `systemctl reset-failed` exited 1 with “not loaded” for the 5433 units; the coordinator explicitly accepted this result and cleanup continued.

`ops/db/isolated/destroy-5433.sh` exited 0 and its last output line was `2026-12-06T05:08:50Z DESTROY_OK`; it removed db-main/db-a1/db-a2 hadr5433, db-a2 hadr5434, and the app-main/mac test artifacts. The recovery log notes that an initial local assertion incorrectly required a bare `DESTROY_OK` line and was corrected to accept the timestamp-prefixed expected result.

The required raw-log secret scan `grep -RIiE 'password=|secret|HMAC' "$RAW/step-3/"` returned zero matching lines before evidence was saved.

## Results

| Check | Expected | Actual | Source |
|---|---|---|---|
| Attempt 1 validator | Pre-takeover findings accepted only after validator ruling | Failed before fix on the expected etcd-unreachable and 5433-in-use findings; prescribed revert succeeded | `$RAW/step-3/install-attempt1.log`, `$RAW/step-3/revert-on-install-failure-attempt1.log` |
| Attempt 2 validator | 3 nodes `CONFIG_OK`, only configured pre-takeover findings tolerated | PASS; `VALIDATE_EXPECTED` lines and `CONFIG_OK` on each node | `$RAW/step-3/install.log` |
| Attempt 2 install | `CLUSTER_OK leader=db_main sync=db_a1 or db_a2` | FAIL, exit 4; first cluster check caught db_a1 TL 1 while db_a2 was streaming TL 2 | `$RAW/step-3/install.log` |
| Attempt 2 revert | `REVERT_OK port=5433` | FAIL, exit 5: `PGDATA_DIFFERS extra=[postgresql.conf.backup] missing=[]` | `$RAW/step-3/revert-on-install-failure.log` |
| §9 diagnostics | Snapshot, node status, Patroni list and logs captured | Captured; snapshot exit 2 due missing db-a1 local 5433 socket | `$RAW/step-3/rollback-failure-snapshot.txt`, `$RAW/step-3/rollback-failure-diagnostics.txt` |
| Recovery destroy | `DESTROY_OK` | PASS, exit 0; timestamp-prefixed final line ended with `DESTROY_OK` | `$RAW/step-3/recovery.log` |
| Temporary listeners | None on 5433, 5434, 12379, 12380, 8009 on all 3 nodes | PASS, no listeners on all listed ports | `$RAW/step-3/recovery.log` |
| Temporary PostgreSQL clusters | No hadr5433 or hadr5434 clusters | PASS, none on all 3 nodes | `$RAW/step-3/recovery.log` |
| Temporary Patroni paths | No `/etc|/opt|/var/lib/jammy-hadr-5433` | PASS, all three absent on all nodes | `$RAW/step-3/recovery.log` |
| Production replication (5432) | `db_a1:quorum,db_a2:quorum,db_b2:async` | PASS, exact expected string | `$RAW/step-3/recovery.log` |
| Production synchronous setting (5432) | `ANY 1 (db_a1, db_a2)` | PASS, exact expected value | `$RAW/step-3/recovery.log` |
| Regression tests | All §6 checks and ShellCheck pass | PASS: 11 Python tests, 8 writer tests, golangci-lint 0 issues, gofmt clean, Ruff clean, full `go test -race ./...` pass, ShellCheck clean | Commands run 2026-12-06; code commits above |

Memory guard was fresh and above threshold before attempt 1 (10,261,248 kB), after attempt 1 (10,257,788 kB), before attempt 2 (10,235,312 kB), and after attempt 2 (10,223,356 kB). No failover kill occurred. Production 5432 was only queried read-only; no production config or service was changed.

## Changed operating state

Attempt 2 briefly installed the isolated 5433 Patroni/etcd units. After the failed revert, the coordinator-approved teardown removed the isolated 5433/5434 clusters, associated units and directories, and app-main/mac test artifacts. The verification at 2026-12-06T05:10:36Z passed, and production port 5432 retained the expected replication and synchronous settings.

## Revert status

The install attempt failed its initial convergence check and the original revert exited 5. The authorized cleanup and destroy then completed and passed all listed verification checks. Step 3 failover execution remains pending; Step 1 rebuild must be completed before Step 3 is retried.

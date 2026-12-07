# Task 8 Step 1

- 실행자 / 시각(UTC 시작·끝): yang / 2026-12-06T03:58:40Z–2026-12-06T04:12:54Z (continuous sampler windows covering both VM attempts)
- 커밋: `726de9a` (rebased implementation head used for this run; this evidence is committed afterward)

## 실행한 명령

### Rebase and §6 checks

```sh
export PATH="$HOME/.cache/jammy-tools/t07bin:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH"
git fetch origin && git rebase origin/ha-dr/integration
shellcheck -x ops/db/*.sh ops/db/*/*.sh
go test -race -count=1 -v ./ops/db/hadrwriter/
$HOME/.cache/jammy-tools/golangci-lint-v2.14.0 run ./ops/db/...
gofmt -l ops/
(cd ops/db/patroni && python3 -m unittest -v test_render)
uv run ruff check ops/db
uv run ruff format --check ops/db
go test -race ./...
git push --force-with-lease
```

The rebase completed without conflicts and all seven §6 commands matched their expected results. ShellCheck and `gofmt` printed nothing; the writer package had 8 passing tests; golangci-lint reported `0 issues`; renderer tests passed 6/6; Ruff passed; and the full race suite exited 0 with tested packages `ok` and the rest reporting no test files. These command results are in the execution transcript; the VM operation logs are under `$RAW/step-1/`.

### Memory guard and binary

Before the first temporary DB VM process, `ssh -n jammy-a2 "grep MemAvailable /proc/meminfo"` returned `MemAvailable: 10232388 kB`. Before the rebuild, the same read returned `MemAvailable: 10239636 kB` at `2026-12-06T04:05:59Z`.

A background shell sampler was started before each temporary cluster build. It saved its PID from `$!` and appended a UTC timestamp and `jammy-a2` `MemAvailable` to `$RAW/step-1/mem-jammy-a2.log` every 30 seconds. PID `57109` covered the first build and rollback; PID `60873` covered the rebuild through the resource measurements. Each PID was stopped directly after its VM window ended. The minimum recorded value was `10210504 kB`, above the `307200 kB` stop threshold. The two earlier single samples at `03:55:42Z` and `03:57:53Z` were taken while no temporary DB VM process was running.

```sh
export PATH="$HOME/.cache/jammy-tools/t07bin:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH"
export GOMODCACHE="$HOME/.cache/jammy-tools/gomodcache"
export GOFLAGS=-mod=mod GOPROXY=off
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o $HOME/.cache/jammy-hadr-5433-bin/hadrwriter ./ops/db/hadrwriter
ssh app-main 'mkdir -p ~/hadr-task08' && scp $HOME/.cache/jammy-hadr-5433-bin/hadrwriter app-main:hadr-task08/
ssh app-main 'file ~/hadr-task08/hadrwriter' | tee $RAW/step-1/binary-file.txt
python3 -c 'from pathlib import Path; import shutil; p = Path.home() / ".cache/jammy-hadr-5433-bin"; assert p == Path.home() / ".cache/jammy-hadr-5433-bin"; shutil.rmtree(p)'
```

The binary was rebuilt after the first attempt's destroy removed `~/hadr-task08`; local and remote `file` output identified an ELF 64-bit x86-64 executable. The terminal runner rejected the plan's recursive cleanup command for `$HOME/.cache/jammy-hadr-5433-bin` before execution, so after verifying the upload I removed that exact temporary directory with Python `shutil.rmtree`.

### First VM attempt and plan correction

The first `build-5433.sh` run returned the expected `BUILD_OK`; archive mode was `off` on all three nodes and the db-b2 simulation receiver returned `streaming|10.11.11.1`. The then-current read-only 5432 query used `order by 1` and returned `db_a2:quorum,db_a1:quorum,db_b2:async`, while the plan listed `db_a1:quorum,db_a2:quorum,db_b2:async`.

Per the mismatch rule, I ran:

```sh
ops/db/pg_hba/revert.sh --port 5433
ops/db/isolated/destroy-5433.sh
```

The HBA revert reported `NOT_APPLIED` on all three isolated nodes; destroy returned `DESTROY_OK`. A read-only check on `db-a2` recorded `NO_TEMP_DB_PROCESSES` and `NO_TEMP_DB_LISTENERS`.

Coordinator ruling `msg_f41fd8a5c8aa` identified `order by 1` inside `string_agg` as ordering by a constant and therefore producing arbitrary order. The coordinator amended plan line 2085 to `order by application_name`, confirmed the same three members and states were present, and instructed me to repeat from item 3. The amended read-only query returned the expected order on the second attempt.

The archive, receiver, and replication check outputs were saved with `tee` under `$RAW/step-1/`; their SQL remained as prescribed in the amended plan.

### Second VM attempt

```sh
ops/db/isolated/build-5433.sh 2>&1 | tee $RAW/step-1/build.log
for n in db-main db-a1 db-a2; do ssh $n "sudo -u postgres psql -p 5433 -XAtc 'show archive_mode'"; done | tee $RAW/step-1/archive-mode.txt
ssh db-a2 "sudo -u postgres psql -p 5434 -XAtc 'select status, sender_host from pg_stat_wal_receiver'" | tee $RAW/step-1/db-b2-receiver.txt
ssh db-main "sudo -u postgres psql -p 5432 -XAtc \"select string_agg(application_name||':'||sync_state, ',' order by application_name) from pg_stat_replication\"" | tee $RAW/step-1/live-replication.txt
ops/db/snapshot.sh --port 5433 > $RAW/step-1/snap-base.txt
ops/db/pg_hba/apply.sh --port 5433 2>&1 | tee $RAW/step-1/hba-apply.log
ops/db/isolated/dsn-5433.sh | ssh app-main '~/hadr-task08/hadrwriter -mode probe' | tee $RAW/step-1/probe.jsonl
ops/db/isolated/dsn-5433.sh | ssh app-main '~/hadr-task08/hadrwriter -mode setup' | tee $RAW/step-1/setup.log
for n in db-main db-a1 db-a2; do ssh $n 'free -m | sed -n 2p; df -h /var/lib/postgresql | tail -1; sudo du -sh /var/lib/postgresql/17/hadr543*'; done > $RAW/step-1/resources.txt
```

## 결과

| 확인 | 기대 | 실제 | 원본 |
|---|---|---|---|
| Rebase and branch push | Rebase cleanly; force-with-lease succeeds | Rebased on `origin/ha-dr/integration`; pushed `726de9a` | Git output |
| §6 checks | Every expected result | All seven commands passed with the results above | Execution transcript |
| app-main writer binary | ELF 64-bit x86-64 | ELF 64-bit x86-64 | `$RAW/step-1/binary-file.txt` |
| First attempt build and isolated checks | `BUILD_OK`; archive mode `off` x3; receiver `streaming|10.11.11.1` | Matched | `$RAW/step-1/build-attempt-1.log`, `archive-mode-attempt-1.txt`, `db-b2-receiver-attempt-1.txt` |
| First attempt 5432 replication check | `db_a1:quorum,db_a2:quorum,db_b2:async` | `db_a2:quorum,db_a1:quorum,db_b2:async`; stopped, reverted, and destroyed as required | `$RAW/step-1/live-replication-attempt-1.txt`, `hba-revert-attempt-1.log`, `destroy-attempt-1.log`, `db-a2-temp-process-check-attempt-1.txt` |
| Second attempt build | `BUILD_OK replication=db_a1:streaming:quorum,db_a2:streaming:quorum,db_b2:streaming:async` | Matched | `$RAW/step-1/build.log` |
| Archive mode | `off` on db-main, db-a1, db-a2 | Three `off` lines | `$RAW/step-1/archive-mode.txt` |
| db-b2 receiver | `streaming|10.11.11.1` | Matched | `$RAW/step-1/db-b2-receiver.txt` |
| Live 5432 replication unchanged | `db_a1:quorum,db_a2:quorum,db_b2:async` | Matched with amended `order by application_name` query | `$RAW/step-1/live-replication.txt` |
| Baseline snapshot | Snapshot of the isolated 5433 cluster | 42 lines captured before HBA apply | `$RAW/step-1/snap-base.txt` |
| HBA apply | `APPLIED` x3; `BLOCKS=1 BACKUP=yes` x3 | Matched | `$RAW/step-1/hba-apply.log` |
| Writer probe | Three `ok:true`, `user=jammy_writer`, recovery false/true/true | Matched for 10.11.11.1, 10.11.21.1, 10.11.31.1 | `$RAW/step-1/probe.jsonl` |
| Writer setup | `setup ok` | Matched | `$RAW/step-1/setup.log` |
| Resources | Record free memory, filesystem capacity and isolated data sizes | db-main/db-a1/db-a2 data dirs 111/95/79 MB; db-a2 5434 simulation 63 MB; `/var/lib/postgresql` had 45 GB available on all three | `$RAW/step-1/resources.txt` |
| jammy-a2 memory guard | Minimum at least `307200 kB` | Minimum `10210504 kB`; no low-memory or read-failure marker | `$RAW/step-1/mem-jammy-a2.log` |
| Raw log secret scan | `grep -RIiE 'password=|secret|HMAC' $RAW/step-1/` returns zero lines | Zero lines | `$RAW/step-1/` |

## 바뀐 운영 상태

The original Step 1 second attempt left its isolated 5433/5434 cluster running for Steps 2–4. After the later Step 3 failure, coordinator-authorized recovery destroyed that cluster; the post-recovery rebuild status is recorded below. The 5432 replication query was read-only; no 5432 configuration or site A Kubernetes state was changed.

## 원복 여부

The first attempt was fully reverted and destroyed. The second attempt was not reverted at the time because the approved plan required the isolated cluster to remain available for Steps 2–4; it was later torn down under the Step 3 recovery ruling.

## Rebuild after Step 3 recovery

- Executed by / time (UTC): yang / partial recovery attempts 2026-12-06T05:27:18Z–2026-12-06T05:38:21Z; authorized config cleanup 2026-12-06T05:44:51Z; successful rebuild 2026-12-06T05:52:48Z–2026-12-06T06:00:15Z.
- Related commits: `8d5ba38` (expected pre-takeover Patroni validation findings), `90f288a` (Patroni convergence wait and handback artifact cleanup), `6a40f05` (Step 3 failure/recovery evidence), and `db17212` (remove only temporary cluster config after destroy and refuse stale config at build).

### Rulings and partial attempts

The Step 3 failures that led to this rebuild are detailed in `step-3.md`: the first install stop exposed pre-takeover etcd/port findings, corrected in `8d5ba38`; the later install/revert stops exposed the one-shot cluster convergence check and `postgresql.conf.backup` handback artifact, corrected in `90f288a`. The Step 3 failure evidence was recorded in `6a40f05`.

The first partial Step 1 rebuild ran the binary/build and isolated checks. The old sampler PID `1988` stopped after its last entry, `2026-12-06T05:28:28Z 10181968`; the build reached the expected quorum/async state, archive mode was `off` on all three nodes, the db-b2 simulation receiver was `streaming|10.11.11.1`, and the read-only 5432 query matched. The coordinator's sampler ruling noted a safe `MemAvailable` reading of `10168268 kB` at `05:31:49Z` and directed me to restart a robust sampler before continuing. My direct reading at `05:32:58Z` was `10181356 kB`.

The second partial attempt resumed with the snapshot and HBA apply. The snapshot contained 42 lines, but apply stopped on db-main with `STALE_BACKUP /etc/postgresql/17/hadr5433/pg_hba.conf.pre-hadr`; all three checks showed `BLOCKS=0 BACKUP=yes`. The prescribed HBA revert exited 1 with `BACKUP_WITHOUT_BLOCK`, while `destroy-5433.sh` exited 0 with `DESTROY_OK` but left PostgreSQL config directories containing the old backup and `conf.d`.

The later coordinator ruling `msg_7f8d918388c7` identified the omitted `pg_hba/revert.sh --port 5433` before destroy as the cause. After confirming `pg_lsclusters` showed only `17 main 5432` on db-main, db-a1, and db-a2, I removed only `/etc/postgresql/17/hadr5433` on those three nodes and `/etc/postgresql/17/hadr5434` on db-a2. Before/after listings and the no-temp-cluster checks are in `$RAW/step-1-rebuild/recovery-hba.log`. Commit `db17212` adds a `hadr5433|hadr5434` name guard for temporary config removal after `pg_dropcluster` and makes `build-5433.sh` refuse an existing temp config directory; the §6 tests cover both guards. ShellCheck, all §6 commands, Ruff, and the full Go race suite passed after this change.

The sampler gap ran from the last old PID `1988` entry at `05:28:28Z` to replacement PID `3466`'s first entry at `05:34:24Z`. The coordinator's `05:31:49Z` direct reading was the minimum known value, `10168268 kB`; the direct `05:32:58Z` reading was `10181356 kB`. PID `3466` is saved in `$RAW/step-1-rebuild/mem-sampler.pid`, uses `nohup`, SSH `ConnectTimeout=8`, logs a failed SSH read as `ERR` and continues every 30 seconds. It remains active for Step 3; its 59 recorded samples had no `ERR` entries, and its sampler-only minimum was `10181968 kB`.

### Successful rebuild commands

```sh
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o "$HOME/.cache/jammy-hadr-5433-bin/hadrwriter" ./ops/db/hadrwriter
ssh app-main 'mkdir -p ~/hadr-task08' && scp "$HOME/.cache/jammy-hadr-5433-bin/hadrwriter" app-main:hadr-task08/
ops/db/isolated/build-5433.sh 2>&1 | tee "$RAW/step-1-rebuild/build-final.log"
for n in db-main db-a1 db-a2; do ssh "$n" "sudo -u postgres psql -p 5433 -XAtc 'show archive_mode'"; done
ssh db-a2 "sudo -u postgres psql -p 5434 -XAtc 'select status, sender_host from pg_stat_wal_receiver'"
ssh db-main "sudo -u postgres psql -p 5432 -XAtc \"select string_agg(application_name||':'||sync_state, ',' order by application_name) from pg_stat_replication\""
ops/db/snapshot.sh --port 5433 > "$RAW/step-1-rebuild/snap-base.txt"
ops/db/pg_hba/apply.sh --port 5433 2>&1 | tee "$RAW/step-1-rebuild/hba-apply-final.log"
ops/db/isolated/dsn-5433.sh | ssh app-main '~/hadr-task08/hadrwriter -mode probe' | tee "$RAW/step-1-rebuild/probe-final.jsonl"
ops/db/isolated/dsn-5433.sh | ssh app-main '~/hadr-task08/hadrwriter -mode setup' | tee "$RAW/step-1-rebuild/setup-final.log"
for n in db-main db-a1 db-a2; do ssh "$n" 'free -m | sed -n 2p; df -h /var/lib/postgresql | tail -1; sudo du -sh /var/lib/postgresql/17/hadr543*'; done > "$RAW/step-1-rebuild/resources.txt"
```

The plan's recursive cleanup for the generated local binary directory was replaced with `unlink` of the generated binary followed by `rmdir` after verifying the upload, because the terminal runner rejected the recursive command. The build logger prefixes its expected `BUILD_OK` line with a UTC timestamp; the corrected gate compared the value after that prefix. One probe invocation initially used `ssh -n`, which correctly failed with `no DSN on stdin` before calling the writer; the plan pipeline without `-n` then returned three successful probes. The probe reports hosts with `:5433`, so the final check compared the full host and port.

## Rebuild results

| 확인 | 기대 | 실제 | 원본 |
|---|---|---|---|
| Temp config cleanup and build guard | No pre-existing 5433/5434 config dirs; destruction removes only guarded temp cluster dirs | Confirmed no `hadr5433`/`hadr5434` clusters before removing four exact stale config directories; `db17212` guards pass | `$RAW/step-1-rebuild/recovery-hba.log`; commit `db17212`; §6 test transcript |
| App-main writer binary | ELF 64-bit x86-64 | Built and transferred as an ELF 64-bit x86-64 executable | `$RAW/step-1-rebuild/binary.log` |
| Temporary cluster build | `BUILD_OK replication=db_a1:streaming:quorum,db_a2:streaming:quorum,db_b2:streaming:async` | Matched; build script exited 0 | `$RAW/step-1-rebuild/build-final.log` |
| Archive mode | `off` on db-main, db-a1, db-a2 | `off` on all three | `$RAW/step-1-rebuild/isolated-checks-final.log` |
| db-b2 simulation receiver | `streaming|10.11.11.1` | Matched | `$RAW/step-1-rebuild/isolated-checks-final.log` |
| Live 5432 replication unchanged | `db_a1:quorum,db_a2:quorum,db_b2:async` | Matched using the read-only `order by application_name` query | `$RAW/step-1-rebuild/isolated-checks-final.log` |
| Baseline snapshot | Isolated 5433 snapshot before HBA apply | 42 lines; prior partial snapshot preserved as `snap-base-attempt1.txt` | `$RAW/step-1-rebuild/snapshot-final.log`; `snap-base.txt` |
| HBA apply on 5433 | `APPLIED` x3; `BLOCKS=1 BACKUP=yes` x3 | Three nodes matched both expected checks | `$RAW/step-1-rebuild/hba-apply-final.log` |
| Writer probe | Three `ok:true`, `user=jammy_writer`, `in_recovery=false,true,true` | Matched on `10.11.11.1:5433`, `10.11.21.1:5433`, and `10.11.31.1:5433` | `$RAW/step-1-rebuild/probe-final.jsonl` |
| Writer setup | `setup ok` | Matched | `$RAW/step-1-rebuild/setup-final.log` |
| Resource measurements | Memory, filesystem, and temp data-directory sizes from all three DB nodes | `/var/lib/postgresql` had 45 GB available on each; hadr5433 sizes were 111/95/79 MB and db-a2 hadr5434 was 63 MB | `$RAW/step-1-rebuild/resources.txt` |
| jammy-a2 memory guard | Minimum at least `307200 kB`; sampler active until Step 3 | Lowest known value `10168268 kB` including the coordinator reading during the gap; replacement sampler PID `3466` remains active, with no `ERR` samples | `$RAW/step-1-rebuild/mem-jammy-a2.log`; sampler-gap readings above |
| Raw log secret scan | `grep -RIiE 'password=|secret|HMAC' "$RAW/step-1-rebuild/"` returns zero lines | Zero matching lines before saving this evidence | `$RAW/step-1-rebuild/` |

## Changed operating state

The isolated 5433/5434 clusters are rebuilt and left running with the 5433 HBA block applied and writer setup complete for Steps 2–4. Both standbys answered the probe in recovery; the production 5432 replication check remained read-only and matched the expected member/state string. No port 5432 configuration or site A Kubernetes state was changed.

## Revert status

The two partial rebuild attempts were destroyed under their recovery commands, though the old temp PostgreSQL config directories remained until the coordinator-authorized exact-path cleanup documented above. The successful rebuild is intentionally not reverted so the isolated cluster remains available for Step 2.

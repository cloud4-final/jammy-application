# Task 8 Step 2
- 실행자 / 시각(UTC 시작·끝): yang / 2026-12-06T04:27:13Z–2026-12-06T04:32:12Z
- 커밋: `f882749` (Step 1 implementation and evidence head before this evidence commit)

## 실행한 명령

```sh
S=$RAW/step-2; mkdir -p $S
ops/db/isolated/dsn-5433.sh | ssh app-main '~/hadr-task08/hadrwriter -mode write -run-id s2-arm1 -duration 90s' > $S/writer.jsonl &
W=$!
sleep 20
ssh db-main 'date -u +%s.%N; sudo systemctl kill --kill-whom=all --signal=SIGKILL postgresql@17-hadr5433.service' > $S/kill.txt
wait $W
for n in db-a1 db-a2; do ssh $n "sudo -u postgres psql -p 5433 -XAtc 'select pg_is_in_recovery()'"; done > $S/standbys.txt
ssh db-main 'sudo systemctl reset-failed postgresql@17-hadr5433.service; sudo systemctl start postgresql@17-hadr5433.service'
sleep 10
scp $S/writer.jsonl app-main:hadr-task08/s2.jsonl
ops/db/isolated/dsn-5433.sh | ssh app-main '~/hadr-task08/hadrwriter -mode verify -run-id s2-arm1 -in ~/hadr-task08/s2.jsonl' > $S/summary.json; echo "verify_exit=$?" >> $S/summary.json
ops/db/snapshot.sh --port 5433 | diff $RAW/step-1/snap-base.txt - > $S/snapshot-diff.txt
diff_rc=$?
printf 'snapshot_diff_exit=%s\n' "$diff_rc" >> $S/snapshot-diff.txt
ssh db-main "sudo -u postgres psql -p 5433 -XAtc \"select application_name||':'||state from pg_stat_replication where application_name in ('db_a1','db_a2') order by application_name\"" | tee $S/standbys-after.txt
grep -RIiE 'password=|secret|HMAC' $RAW/step-2/
```

Guard checks used the lead's `$RAW/lead-guard/mem-jammy-a2.log`; no local sampler was started. Before starting the writer, the last line was `2026-12-06T04:27:00Z 10239988`, read at `04:27:13Z` (13 seconds old). Before the kill, it was `2026-12-06T04:27:33Z 10257952`, read at `04:28:05Z` (32 seconds old). Both values exceeded `307200 kB`.

After the planned restart and verification, I saved a read-only final health check with `ssh db-main` querying port 5433 for `db_a1` and `db_a2` replication states. I also captured the snapshot diff to `$RAW/step-2/snapshot-diff.txt`; the only differences were the three `pg_hba.conf` SHA256 lines, as expected because the Step 1 baseline predates HBA apply.

## 결과

| 확인 | 기대 | 실제 | 원본 |
|---|---|---|---|
| Lead memory guard before writer | Last sample <=2 minutes old and `MemAvailable` >= `307200 kB` | 13 seconds old; `10239988 kB` | `$RAW/step-2/guard-before-start.txt` |
| Lead memory guard before kill | Last sample <=2 minutes old and `MemAvailable` >= `307200 kB` | 32 seconds old; `10257952 kB` | `$RAW/step-2/guard-before-kill.txt` |
| Primary kill | SIGKILL only `postgresql@17-hadr5433.service` after 20 seconds | Command exit 0 at `2026-12-06T04:28:07Z` | `$RAW/step-2/kill.txt` and execution transcript |
| Standbys during outage | `t` on db-a1 and db-a2 | `t` on both; no promotion | `$RAW/step-2/standbys.txt` |
| Writer verification | `recovered=false`, `post_fail_commits=0`, `promotion_s=-1`, `commit_loss=0`, `write_gap_s >= 65`, `verify_exit=1` | `false`, `0`, `-1`, `0`, `70.292`, `1`; also `attempts=900`, `commits=198`, `fails=702`, `orphan_commits=1` | `$RAW/step-2/summary.json`; writer output `$RAW/step-2/writer.jsonl` |
| Snapshot after restart | Only HBA SHA differs from `$RAW/step-1/snap-base.txt` | Only three `pg_hba.conf` SHA256 lines differed; `diff` exit 1 due to those expected changes | `$RAW/step-2/snapshot-diff.txt` |
| Final standby health | Both standbys streaming | `db_a1:streaming`, `db_a2:streaming` | `$RAW/step-2/standbys-after.txt` |
| Secret scan | `grep -RIiE 'password=|secret|HMAC' $RAW/step-2/` returns zero lines | Zero lines | `$RAW/step-2/` |

## 바뀐 운영 상태

The temporary 5433 primary was stopped at `2026-12-06T04:28:07Z` for the planned write-stop experiment and restarted with the §8.3 recovery command. The isolated cluster is healthy and remains running for later steps; both standbys are streaming. No port 5432 command or configuration was used.

## 원복 여부

The §8.3 revert was the prescribed `systemctl reset-failed` and `systemctl start` for the temporary 5433 primary. It succeeded, and the final check confirmed both standbys streaming; the isolated cluster was left running.

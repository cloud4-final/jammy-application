# Site B 승격과 Site A 복귀 Runbook

이 절차는 A 거점 장애 시 B를 writer로 승격하고, 복구된 A를 standby로 재합류시킨 뒤 필요하면 다시 A로 되돌린다. 실거점의 A는 현재 `DR_A_LEASE_MODE=disabled`이며 `writeFence=false`다. 운영 중 두 operator가 동시에 이 runbook을 실행하지 않는다.

## 1. B 승격 전 확인

승격은 A 거점 상실이 확인된 경우에만 시작한다. A 정지는 host 전원 차단을 확인하거나 `db-main` PostgreSQL과 A의 k3s workload가 정지한 것을 확인한다. A가 `LEASE_MODE=disabled`인 동안 lease 만료만으로 A 장애를 판단할 수 없다. 이 확인이 끝나지 않으면 승격하지 않는다.

## 2. 사전 준비

- Task 13 적용 상태와 B의 `jammy-platform-dispatcher` 및 Helm release를 확인한다.
- `KUBECONFIG_B`는 `cp-b2`의 kubeconfig를 읽기 전용으로 복사한 파일을 사용한다. 각 operator는 본인의 tunnel port를 사용한다. A 복귀 절차에는 `KUBECONFIG_A`도 준비한다.
- `DR_IMAGE_TAG`, `uv`, AWS credential을 준비한다. B의 S3 credential은 Secret `jammy-meter-s3`의 `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` key에 둔다. B dispatcher의 DynamoDB lease용 AWS credential은 app Secret `jammy-platform-secrets`의 `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` key에 둔다(2026-12-06 live B에는 없음: 승격 전에 추가). Secret 확인:

  ```sh
  kubectl --kubeconfig "$KUBECONFIG_B" -n jammy get secret jammy-meter-s3 -o name
  ```

- DynamoDB table `jammy-lease`가 있고 partition key가 `lease_id`인지 확인한다. SQS queue URL은 `DR_EXTRA_VALUES`가 가리키는 values 파일에 둔다.
- 증거 디렉터리를 정하고 `DR_EVIDENCE_DIR`로 export한다. A Deployment replica 수를 저장하는 파일은 기본적으로 `$DR_EVIDENCE_DIR/a-replicas.tsv`다. 기존 파일은 덮어쓰지 않는다.

`jammy-meter-s3`가 없으면 기본 승격은 takeover 전에 exit 12로 멈춘다. 비상 경로 `--allow-no-s3`는 `archiver`와 `portal-publisher`를 0으로 두고 아래 경고를 stderr와 `dr.log`에 남긴다. JetStream raw stream은 `maxAge 6h` 동안 버퍼링하므로 6시간 안에 Secret을 만들어야 하며, 그동안 archive가 지연되고 portal publish는 중단된다. Secret 생성 후에는 flag 없이 같은 승격 명령을 다시 실행해 원래 replica 수로 복구한다.

```text
WARN s3-secret-missing: archiver and portal-publisher scaled to 0; archiving is delayed while JetStream buffers (raw maxAge 6h) and portal publish is paused
```

## 3. Site B 승격

확인한 뒤 한 번 실행한다.

```sh
ops/dr/promote-b.sh --env ops/dr/env/live.sh --a-confirmed-down
```

`DR_A_LEASE_MODE=disabled`이므로 `--a-confirmed-down`이 필요하다. 정상 출력은 takeover의 `TAKEOVER at=<lease time> db=<B clock> epoch=<E>`와 마지막 `PROMOTED epoch=<E>`다. script 순서는 lease takeover, epoch 검사, 필요 시 명시적인 realign, DB 승격, epoch 재검사, B dispatcher와 fence 복구 확인, Helm activation이다. Helm 대기 실패는 자동 rollback하지 않는다. 원인을 고치고 같은 명령을 다시 실행한다.

| exit | 의미와 조치 |
|---:|---|
| 2 | argument 또는 `--env` 파일 오류. 호출을 바로잡는다. |
| 10 | B preflight 실패 또는 `--a-confirmed-down` 누락. 변경 없이 멈춘다. |
| 11 | lease takeover 실패. A가 실제로 정지했는지 확인하고 lease 상태를 기록한다. |
| 12 | B S3 Secret 누락. Secret을 만들거나 승인된 비상 경로에 한해 `--allow-no-s3`를 사용한다. |
| 20 | lease epoch가 PostgreSQL fence/command epoch와 맞지 않는다. 멈추고 출력된 realign 제안을 검토한다. operator가 승인한 경우에만 같은 명령에 `--realign`을 붙인다. |
| 21 | lease realign 조건부 update 실패. `lease.py get`과 PostgreSQL epoch를 다시 확인한다. |
| 30 | PostgreSQL 승격 실패 또는 timeout. 자동으로 workload를 scale하지 않는다. 상태를 보존하고 원인을 조사한다. |
| 40 | B dispatcher가 fence를 해제하지 못했다. dispatcher image의 lease table 설정과 B fence row를 확인한다. |
| 50 | Helm activation 실패. rollback하지 않는다. 상태를 보존하고 같은 명령을 재실행한다. |

승격 전에 중단되어 lease holder가 B에 남았다면, A가 다시 lease를 획득할 수 있는 상태인지 확인하고 만료된 뒤에만 반환한다.

```sh
uv run --no-project --python 3.14.10 --with boto3==1.43.127 \
  ops/dr/lease.py --endpoint "${DR_DDB_ENDPOINT:-}" --table jammy-lease \
  takeover --holder A --wait 30
```

승격 후에는 자동 rollback하지 않는다. 상태를 유지하고 원인을 고친 뒤 같은 승격 명령을 재실행한다.

## 4. 승격 후 확인

다음을 기록하고 확인한다.

1. `lease.py get` 결과의 holder가 `B`이고 epoch가 `TAKEOVER` 출력과 일치한다.
2. B의 `jammy.site_lease_state` row가 현재 epoch, `holder=true`, `fenced=false`이며 `renewed_at`이 최근 10초 안이다.
3. 기존 instruction API 검증 절차로 write 요청을 보내고 accepted 응답 `202`를 확인한다. 요청 실패 시 A 또는 B에 임의로 write를 재시도하지 않는다.
4. `kubectl --kubeconfig "$KUBECONFIG_B" -n jammy get deploy`로 B workload 상태를 기록한다.

Epoch와 fence row는 B의 `jammy` DB에서 확인한다. `<E>`는 `TAKEOVER` 출력의 epoch다.

```sql
SELECT (SELECT COALESCE(max(epoch),0) FROM (SELECT epoch FROM jammy.site_lease_state
          UNION ALL SELECT epoch FROM jammy.commands) e) AS f_all,
       (SELECT COALESCE(max(epoch),0) FROM jammy.site_lease_state
          WHERE site_id <> 'jammy-b') AS f_other;

SELECT count(*)=1 FROM jammy.site_lease_state WHERE site_id='jammy-b' AND epoch=<E>
  AND holder AND NOT fenced AND renewed_at > clock_timestamp() - interval '10 seconds';
```

Epoch misaligned(exit 20) 원인은 lease item의 재생성 또는 복원일 수 있다. `lease.py get`과 PostgreSQL의 `jammy.site_lease_state`, `jammy.commands` 최대 epoch를 기록한 뒤 권한이 있는 operator만 다음 명령을 실행한다.

```sh
ops/dr/promote-b.sh --env ops/dr/env/live.sh --a-confirmed-down --realign
```

운영 중 이미 승격된 뒤 misalignment를 발견했다면 `lease.py realign --holder B --from E --to F_ALL+1`을 사용한다. PostgreSQL은 수정하지 않는다. dispatcher는 다음 tick에서 새 epoch를 읽는다.

## 5. A 복구와 재합류

`rejoin`은 A 앱을 DB에 쓰지 못하게 한 채 A PostgreSQL을 B의 standby로 재합류시킨다. live A는 write fence가 없으므로 `rejoin`이 끝나도 앱 replica를 0으로 유지한다.

1. Re-clone 전에 A의 미복제 행을 보존한다. `db-main`에서 `pg_dump -d jammy -t jammy.instructions -t jammy.commands`를 실행하고 dump를 안전한 operator 지정 위치에 보관한다. Re-clone은 이 행을 덮어쓸 수 있다.
2. 실행한다.

   ```sh
   ops/dr/demote-a.sh --env ops/dr/env/live.sh rejoin
   ```

   live에서는 권한상 `pg_rewind`를 사용할 수 없으므로 exit 32 `RECLONE PENDING: re-clone db-main, then run rejoin --recloned`가 예상 결과다. A 앱과 A PostgreSQL은 정지 상태로 둔다.

3. 아래 §6 절차로 `db-main`을 새 주 DB `db-b2`에서 re-clone한다.
4. `db-a1`, `db-a2`를 각각 새 주 DB `db-main`에서 다시 만들고 한 대가 streaming 된 뒤 다음 대를 진행한다. 두 replica 모두 `db-main`에서 streaming이어야 failback할 수 있다.
5. 재합류를 마친다.

   ```sh
   ops/dr/demote-a.sh --env ops/dr/env/live.sh rejoin --recloned
   ```

   `A apps kept at 0: writeFence off`와 exit 0을 확인한다. 이때까지 A 앱을 시작하지 않는다.

## 6. Live PostgreSQL re-clone 절차

이 절차는 live의 옛 주 DB 재합류에 쓴다. Task 8 CONTRACT에서 언급한 `pg_rewind`와 다르며, DB role은 변경하지 않고 기존 `replicator`만 사용한다. `<new>`는 새 주 DB 또는 cascading 원본, `<old>`는 다시 만들 DB다.

### 6.1 연결 허용과 slot 확인

`<new>`가 `db-b2`일 때만 `<new>`의 `/etc/postgresql/17/main/pg_hba.conf`를 `pg_hba.conf.pre-dr`로 복사하고, re-clone할 각 `<old>`의 IP에 다음 규칙을 한 줄 추가한다. 변경 후 local PostgreSQL에서 `select pg_reload_conf()`를 실행하고 `select count(*) from pg_hba_file_rules where error is not null`이 `0`인지 확인한다. `<new>`가 `db-main`이면 규칙이 이미 있다. failback이 끝나면 원본 `pg_hba.conf`를 복원하고 다시 reload한다.

```text
hostssl replication replicator <old IP>/32 scram-sha-256
```

`<new>`의 local PostgreSQL에서 대상 slot 상태를 확인한다.

```sql
select active, wal_status from pg_replication_slots where slot_name='<member>';
```

- slot이 없다면 `select pg_create_physical_replication_slot('<member>', true);`로 만든 뒤 `pg_basebackup -S <member>`를 쓴다.
- slot이 `active = f`이고 `wal_status`가 `lost`가 아니면 그대로 재사용한다. 새 slot을 만들지 않는다.
- `active = f`, `wal_status = lost`이면 `select pg_drop_replication_slot('<member>');` 후 없는 경우와 같이 만든다.
- `active = t`이면 중단한다. 다른 walreceiver가 사용 중이므로 slot이나 DB를 변경하지 않는다.

`db-main`에서 기존 `db_a1`, `db_a2`, `db_b2` slot이 보이면 재사용한다. 이미 있는 slot을 `-C`로 만들지 않는다.

### 6.2 Re-clone 실행

먼저 secret 보관소의 replicator password를 대화형으로 입력한다. password를 명령 인자, 터미널 출력, shell history, git, 증거 파일에 남기지 않는다.

```sh
read -rs PW
printf '*:*:*:replicator:%s\n' "$PW" | ssh <old> 'sudo install -o postgres -g postgres -m 0600 /dev/stdin /var/lib/postgresql/.pgpass-dr'
unset PW
```

`<old>`에서 PostgreSQL을 멈춘다. `/var/lib/postgresql/17/main` 또는 보존 경로가 이미 있으면 중단하고 원인을 확인한다.

```sh
sudo systemctl stop postgresql@17-main
sudo cp /var/lib/postgresql/17/main/postgresql.auto.conf /var/lib/postgresql/auto.conf.pre-reclone
sudo mv /var/lib/postgresql/17/main /var/lib/postgresql/17/main.pre-reclone
```

그 뒤 `<old>`에서 실행한다. `-C` 옵션은 사용하지 않는다.

```sh
sudo -u postgres env PGPASSFILE=/var/lib/postgresql/.pgpass-dr \
  /usr/lib/postgresql/17/bin/pg_basebackup \
  -d "host=<new IP> port=5432 user=replicator sslmode=require application_name=<member>" \
  -D /var/lib/postgresql/17/main -X stream -S <member> -R -c fast -P
```

`pg_basebackup -R`이 쓴 `primary_conninfo`, `primary_slot_name`을 정리한다. `auto.conf.pre-reclone`의 `primary_conninfo`를 `<new IP>`로 바꾸어 복원하고 `primary_slot_name = '<member>'`를 설정한다. 그 밖의 설정은 원래 파일과 비교해 원래 값으로 맞춘다. `primary_conninfo`에 password나 `passfile`을 넣지 않는다. 확인:

```sh
grep -c passfile /var/lib/postgresql/17/main/postgresql.auto.conf
grep -c '^primary_slot_name' /var/lib/postgresql/17/main/postgresql.auto.conf
```

결과는 차례로 `0`, `1`이어야 한다. PostgreSQL을 시작한 뒤 `<old>`에서 `pg_is_in_recovery() = t`, `<new>`에서 `<member>|streaming`을 확인한다.

성공·실패와 관계없이 마지막에 임시 password 파일을 삭제하고 삭제 결과를 확인한다.

```sh
ssh <old> 'sudo shred -u /var/lib/postgresql/.pgpass-dr || sudo rm -f /var/lib/postgresql/.pgpass-dr; test ! -e /var/lib/postgresql/.pgpass-dr && echo PGPASS_GONE'
```

`PGPASS_GONE`이 없거나 아래 directory listing에 `.pgpass-dr`가 남아 있으면 멈추고 보고한다.

```sh
ssh <old> 'sudo ls -la /var/lib/postgresql/'
```

Re-clone 실패 시 새 `main`을 `main.failed`로 옮기고 `main.pre-reclone`을 되돌리되 PostgreSQL을 시작하지 않는다. 먼저 임시 password 파일 삭제를 확인하고 멈춰 보고한다. `main.pre-reclone`은 DB 담당자의 확인 전 삭제하지 않는다. 작업 전에 `df`로 data 크기 이상의 여유 공간을 확인한다.

### 6.3 대상 순서

| 대상 `<old>` | 새 원본 `<new>` | `<member>` |
|---|---|---|
| `db-main` | `db-b2` | `db_main` |
| `db-a1` | `db-main` | `db_a1` |
| `db-a2` | `db-main` | `db_a2` |
| `db-b2` (failback 후) | `db-main` | `db_b2` |

`db-a1`을 재합류시켜 streaming을 확인한 뒤 `db-a2`를 진행한다. failback 후 B의 `db-b2` 재합류도 같은 절차를 따르고 `pg_hba.conf`를 원래대로 복원한다.

## 7. B에서 A로 failback

선행 조건은 §5의 A 재합류 1~5 완료다. `db-main`은 B의 standby여야 하며 `db-a1`, `db-a2` 모두 `db-main`에서 streaming이어야 한다. `ANY 1` 동기 복제 조건 때문에 두 replica가 준비되지 않으면 A 앱의 commit이 멈출 수 있다.

operator가 client와 ingest traffic이 B로 더 오지 않는 것을 확인하고, B 앱을 0으로 내려도 된다고 확인한 뒤 실행한다.

```sh
ops/dr/demote-a.sh --env ops/dr/env/live.sh failback --b-confirmed-down
```

live의 `DR_A_LEASE_MODE=disabled` 경로는 A의 lease epoch를 읽지 않는다. B dispatcher를 멈춘 뒤 B의 `jammy-b` fence가 10초 넘게 갱신되지 않는 것을 확인하고, replication lag를 확인한 뒤 B PostgreSQL을 정지한다. 정지 상태와 lag를 재검사한 뒤 A를 승격하고 A의 저장 replica 수로 앱을 복원한다. A의 `writeFence`가 꺼져 있어 A dispatcher는 시작하지 않는다. 마지막으로 B는 standby로 재합류시킨다.

| exit | 의미와 조치 |
|---:|---|
| 2 | argument 또는 `--env` 파일 오류. |
| 10 | B 확인, B 장애 승인, A 앱 정지, `a-replicas.tsv`, 또는 `db-a1`/`db-a2` streaming preflight 실패. 변경 없이 멈춘다. |
| 11 | A lease takeover 실패. B dispatcher와 workload 복구 결과를 확인한다. |
| 20 / 21 | DynamoDB lease mode에서 epoch misalignment 또는 realign update 실패. 상태를 보존하고 조사한다. |
| 30 | A PostgreSQL 승격 실패. 승격 후 자동 rollback은 없다. |
| 31 / 34 | 전환 중 stop, fence, 또는 lag 확인 실패. A 승격 전이면 B PostgreSQL을 시작하고 lease holder를 B로 돌린 뒤 B dispatcher를 시작한다. `disabled` 경로에서는 active values도 복원한다. `dr.log`와 복구 결과를 확인한다. |
| 35 | A는 active지만 B re-clone이 필요하다. B PostgreSQL을 정지 상태로 두고 §6에서 `<old>=db-b2`, `<new>=db-main`으로 재합류한다. |
| 40 / 50 | dispatcher fence 또는 A workload 복구 실패. 상태를 보존하고 조사한다. |
| 60 | 자동 복구 단계도 실패했다. 더 변경하지 말고 현재 상태와 증거를 보고한다. |

3단계 lease takeover 실패는 B PostgreSQL 정지 전이므로 dispatcher B를 다시 시작하고, `disabled` 경로에서는 active values도 복원한다. 단계 4~6 실패는 B PostgreSQL 시작 → lease holder B takeover → dispatcher B 시작 순으로 복구한다. `disabled` 경로에서는 B active values도 복구한다. 복구 단계 중 하나라도 실패하면 exit 60이며 추가 변경을 멈춘다. A PostgreSQL 승격 후에는 자동 rollback하지 않는다.

전환 직후 B에서 A takeover 시각 이후에 만들어진 instruction/command 행 수는 `$DR_EVIDENCE_DIR/old-writes-b.txt`에 기록된다. 승격 후 commit 응답이 불확실하면 client는 같은 `Idempotency-Key`로 재시도해 중복 행을 만들지 않는다. 예상치 못한 상태에서는 추가 명령을 실행하지 않고 상태와 증거를 보존한다.

## 8. Airflow와 알려진 한계

Airflow 리소스는 변경하지 않는다. standby 적용 뒤 다음 명령으로 확인하며 모든 pod가 Running이어야 한다.

```sh
kubectl -n airflow-test get pods
```

비동기 복제라 마지막 수 초의 write가 유실될 수 있다. B 승격 후에는 동기 standby가 없으며, `ANY 1`은 A 내부 replica에 대한 보장이다. B의 k3s는 단일 server다.

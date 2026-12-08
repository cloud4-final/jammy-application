# Patroni 시험 설치 (Task 8, 2026-12-05)

팀 합의 전 **시험용**이다(U2). 실험이 끝나면 `revert.sh`로 반드시 원복한다.

## 무엇을 하나
- `install.sh --port 5433`: 격리 임시 클러스터(`17/hadr5433`, etcd 12379/12380, REST 8009, scope `jammy-a-5433`). 5432에는 손대지 않는다.
- `install.sh` (= `--port 5432`): 운영 클러스터(`17/main`, etcd 2379/2380, REST 8008, scope `jammy-a`).
- `--phase bin`: 바이너리(`/opt/jammy-hadr-PORT`), unit(enable 안 함), 설정(`/etc/jammy-hadr-PORT`, 0600 postgres). 서비스 영향 없음.
- `--phase takeover`: etcd 3대 기동 → db-main, db-a2, db-a1 순서로 Debian unit 정지(런타임 mask) → Patroni 기동. db-main은 수 초 쓰기 정지. db_b2 `primary_conninfo`를 다중 호스트 + `target_session_attrs=read-write`로 바꾼다.
- `revert.sh`: leader가 db_main이 아니면 switchover → 비동기 replica, 동기 replica, db-main 순서로 Patroni 정지 → 원래 `postgresql.auto.conf`·`standby.signal` 복원 → Debian unit 기동 → db_b2 conninfo 복원 → etcd·파일 삭제 → `synchronous_standby_names = ANY 1 (db_a1, db_a2)`와 복제 3줄 확인. exit 4면 사람 판단 필요(아무것도 더 바꾸지 말 것).

## 값
DCS etcd 3대(db-main, db-a1, db-a2), `synchronous_mode: true`, `synchronous_node_count: 1`, `use_pg_rewind: true`, `maximum_lag_on_failover: 16777216`, `ttl 20 / loop_wait 5 / retry_timeout 5`, permanent slot `db_b2`.

## db_b2 (B거점)를 Patroni standby_cluster로 둘 때의 제안 설정 (오늘 설치하지 않음)
```yaml
scope: jammy-b
bootstrap:
  dcs:
    standby_cluster:
      host: 10.11.11.1,10.11.21.1,10.11.31.1
      port: 5432
      primary_slot_name: db_b2
      create_replica_methods: [basebackup]
```
B 전용 DCS가 필요하고 B 수동 승격과 함께 쓰려면 B 승격 절차를 `patronictl edit-config`(standby_cluster 제거)로 바꿔야 한다(기존 `ops/dr/promote-b.sh`는 2026-12-08 정리로 삭제됨). 오늘은 db_b2를 일반 streaming standby로 두고 A 쪽 permanent slot + 다중 호스트 conninfo로 같은 효과를 낸다.

## 확인 명령
- `ssh db-main "sudo -u postgres /opt/jammy-hadr-PORT/venv/bin/patronictl -c /etc/jammy-hadr-PORT/patroni.yml list"`
- 로그: `/var/lib/jammy-hadr-PORT/log/patroni.log`

# DB 담당자 제안서: 주 DB 자동 승격(Patroni)과 `pg_hba` 보완

상태: 2026-12-05 격리 시험·운영 실험 후 **원복 완료**. 팀 OK 시 이 절차로 켠다.

## 1. 요약
- 제안: Patroni 4.1.5 + etcd v3.7.4(db-main, db-a1, db-a2), `ops/db/` 스크립트로 설치·원복.
- 운영 실험 결과(2026-12-05, 40 MB/s + 지시 3초당 1건): 승격 <promotion_s> s, 쓰기 공백 <write_gap_s> s, 지시 실패 <n>건, 커밋 손실 <commit_loss>, db_b2 복제 <지속/끊김 구간>.

## 2. 측정값
| 항목 | 격리 1회 | 격리 2회 | 운영 | 목표 |
|---|---|---|---|---|
| 승격 시간(첫 쓰기 실패 → 새 primary 관측) | <s3> | <s4> | <s7> | < 30 s |
| 쓰기 공백 | | | | < 30 s |
| 커밋 손실 | | | | 0 |
| 실패 응답 뒤 남은 커밋(orphan) | | | | 기록 |
| 옛 주 DB 재합류(pg_rewind) | | | | 성공 |
| db_b2 복제 지속 | | | | 기록 |
| Patroni 넘기기 중 쓰기 공백 | | | | 기록 |
| 원복 중 쓰기 공백 | | | | 기록 |
| 지시 실패(운영) | — | — | | 0 |

원본: `Final-Project/docs/measurements/raw/2026-12-05-ha-dr/db/`.

## 3. 설치 절차
1. `ops/db/pg_hba/apply.sh`
2. `ops/db/patroni/install.sh --phase bin` (무중단)
3. `ops/db/patroni/install.sh --phase takeover` (db-main 수 초 쓰기 정지)
4. 확인: `patronictl list`에 Leader db_main, Sync Standby 1, 모두 running/streaming.

## 4. 원복 절차
`ops/db/patroni/revert.sh` → `ops/db/pg_hba/revert.sh` → `ops/baseline/compare.sh <baseline>` exit 0.

## 5. 위험과 결정할 것
- `pg_rewind`용 `postgres` `hostssl` trust 규칙(A DB 3대 IP). 대안: 전용 rewind role(role 추가 필요).
- `synchronous_mode: true`는 동기 대기 DB를 1대 이름으로 지정. 대안 `synchronous_mode: quorum`(`ANY 1`과 같은 의미).
- db-b2 → db-a2 경로 없음: db_a2 승격 시 db_b2 복제가 끊긴다. 방화벽/WireGuard 경로 추가 또는 db_a2 `nofailover` 태그.
- etcd 평문 HTTP(DB 망 내부). 운영 전환 시 TLS 검토.
- 재부팅 시 Patroni unit은 자동 기동 안 함(시험 설정). 운영 전환 시 enable + Debian unit disable.
- B거점 Patroni `standby_cluster` 안(README) 채택 여부.

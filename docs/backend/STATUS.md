# 애플리케이션 운영 상태

기준 시각 2026-12-08 KST, 12-05~08 시험·정리·작업 결과가 가장 최신이다. 옛 측정(11-26/27)과 다르면 이 문서를 따른다.

## 1. 요약

- 운영 HA/DR은 부분 자동화 상태다. k3s 노드 장애 감지와 스케줄링 가능한 Pod 재생성, Site A NATS R3 리더 선출, VM 자동 시작은 자동이다.
- 운영 DB 승격과 Site A↔B 전환은 수동이다. Site B는 전환에 필요한 서비스와 자격 증명이 부족하다.
- DB 자동 승격과 사이트 간 전환은 격리 시험에서 확인했다. 운영 `archiver-a1`/`archiver-a2`에는 Task 4 S3 재시도 수정 digest가 반영됐고, 나머지 운영 앱에는 Task 3·6·7 개선 코드가 아직 배포되지 않았다.

## 2. 구성

| 구성 | Site A | Site B |
| --- | --- | --- |
| 인프라 | 하이퍼바이저 3대, k3s 서버 `cp-main`, `cp-a1`, `cp-a2`, 앱 노드 `app-main`, `app-a1`, `app-a2` | 앱 노드 `app-b1`, `app-b2`, k3s 서버 `cp-b2` |
| NATS JetStream | `js-a1`, `js-a2`, `js-main`. R3 | `js-b1` 1대. R1 |
| PostgreSQL | `db-main` primary. `db-a1`, `db-a2` 중 1대의 확인을 기다리는 quorum sync `ANY 1` | `db-b1`, `db-b2`. `db-b2`는 Site A primary의 async replica |
| 운영 앱 | ingest, dispatcher, processor, archiver, instruction-api, operator-dashboard, portal-publisher, portal-web (`plantsim` 제거) | instruction-api, operator-dashboard만 실행 (`plantsim` 제거) |

## 3. 되는 것

| 항목 | 확인된 결과와 조건 |
| --- | --- |
| k3s 및 VM | `node-monitor-grace-period=20s`. Task 9에서 운영 `app-a2` 중단 후 NotReady까지 22.9초. 스케줄링 조건이 맞는 Pod는 재생성된다. 운영 PDB 10개. VM은 호스트 기동 시 autostart 설정에 따라 시작한다. |
| NATS R3 | quorum이 유지되면 리더를 자동 선출한다. Task 10의 3노드 Compose hard kill 재시험에서 타깃당 10 MB/s로 리더 변경까지 7.270초를 기록했다. |
| Ingest 멱등 재시도 | Task 3. 동일 배치 재시도 시 중복 적용을 막는 코드가 `main`에 있다. |
| Archiver S3 재시도 | Task 4. S3 업로드 실패 시 재시도 동작을 시험했다. |
| Ingest NATS 재연결 | Task 6. 재연결 대기 250 ms에 jitter를 적용하고 publish를 최대 3초간 재시도한다. 두 값은 설정 기준이다. |
| DB 재연결과 lease | Task 7. DB 재연결과 lease에 따른 단일 실행을 격리 시험에서 확인했다. |
| Patroni 자동 승격 | Task 8. 격리 PostgreSQL 포트 `5433`에서 두 시험의 승격 시간은 각각 17.605초, 18.902초였다. 두 시험 모두 commit 유실 0건. [PR #59](https://github.com/cloud4-final/jammy-application/pull/59) |
| 사이트 전환 | Task 11. 격리 Compose에서 타깃당 20 MB/s로 A→B 18.223초, B→A 21.486초를 기록했다. 지시 유실과 split-brain 쓰기는 각각 0건이었다. |
| Task 14 데이터 흐름 | 시험 플랜트 3기, 각 20 kW. `jammy-load`를 통해 20 kW·12분 지시 → 제어 명령 → ACK → 이행 기준 충족을 확인했다. 운영 `portal-web`은 GHCR 이미지 digest로 배포했다. |
| pgBackRest | 매일 18:00 UTC diff, 토요일 18:00 UTC full. 최신 full은 12-05 18:00 UTC, 최신 diff는 12-06 18:00 UTC였다. |

## 4. 안 되는 것 / 조건부 한계

| 항목 | 운영 상태와 시험 범위 |
| --- | --- |
| DB 자동 장애 조치 | 운영에서는 수동 승격이 필요하다. Patroni, etcd, keepalived는 운영 DB 경로에서 비활성이다. Task 8 운영 단계는 중단 상태다. [PR #59](https://github.com/cloud4-final/jammy-application/pull/59) |
| Ingest 노드 고정 | `ingest-a1`, `ingest-a2`는 각각 `app-a1`, `app-a2`에 고정된 단일 Pod다. Task 9에서 타깃당 10 MB/s로 `app-a2`를 중단했을 때 `ingest-a2`가 35.1초 중단됐다. 해당 시험에서 클라이언트 재시도 기준과 타깃당 20 MB/s는 측정하지 않았다. |
| NATS 리더 부하 | D23에서 `js-a2`가 타깃당 20 MB/s 리더 부하를 감당하지 못했다. 해당 리더들을 `js-a2`에서 옮긴 배치에서 타깃당 10 MB/s까지 확인했다. 메모리 증설과 다른 리더 배치는 미시험이다. |
| NATS hard kill | Task 10의 로컬 R3 Compose에서 raw-a1 리더를 SIGKILL했을 때 `ingest-a1`의 HTTP 202 응답 공백은 6.358~7.523초로 목표인 5초 미만을 넘었다. 재시험은 타깃당 10 MB/s였다. Raft 선출·heartbeat, `PUBLISH_RETRY_TOTAL` 변경, 정상 종료, 다른 부하와 Kubernetes는 미시험이다. |
| NATS meta leader | 운영 NATS에 system account가 없어 meta leader를 수동 이동할 수 없다. |
| 사이트 간 쓰기와 전환 | 운영 `LEASE_MODE=disabled` 상태여서 사이트 간 쓰기 가드가 없다. `wg-aws`는 복구되지 않았고, 운영 Site B 수동 승격 이력은 없다(`ops/dr` 자동화 스크립트는 2026-12-08 정리로 삭제됨). |
| Site B 전환 준비 | Site B에 ingest, dispatcher, processor, archiver, portal 배포와 S3 Secret, AWS 자격 증명, PriorityClass 적용이 없다. `js-b2`는 미설치 상태라 JetStream은 `js-b1` 단독 R1이다. |
| 스트림 보존 | `raw-a1`, `raw-a2`의 `discard: old`는 Task 13까지 사용하는 시험 설정이다. |
| 복구 사본 | VM 디스크 스냅샷을 찾지 못했다. 백업의 외부 사이트 사본은 확인되지 않았다. |

## 5. 서버와 main이 다른 곳

운영 값은 2026-12-08 읽기 전용 점검 결과를 기준으로 한다. 비교 기준은 `main`의 `aef6f27` 이후다.

| 항목 | 운영 | `main` |
| --- | --- | --- |
| 이미지 | 대부분 `0.1.0-2c9501c`(PR #38). `archiver-a1`/`a2`는 S3 재시도 수정 digest(`@sha256:99e43faf...`) 반영, `portal-web`은 `0.1.0-253c1a9`의 GHCR digest 사용 | `2c9501c` 이후 Task 3·4·6·7 코드 포함. `global.image.tag`로 일괄 배포 |
| Dispatcher `PLANT_GATEWAY_URL` | `jammy-platform` Helm rev 12 값은 plantsim. 실행 환경 변수는 `jammy-load`로 수동 설정 | `site-a.yaml`/`site-b.yaml`에서 내부 IP 제거, `--set-string dispatcher.env.PLANT_GATEWAY_URL=...`로 주입 |
| Plantsim | Site A·B 모두 live k8s에서 제거(Helm rev 12/rev 1에는 잔존) | `site-a.yaml`, `site-b.yaml`에서 `plantsim.enabled: false` (D33) |
| Portal publisher | replica 1, `DB_POOL_MAX=2` | replica 2, `DB_POOL_MAX=1`, leader election RBAC |
| Ingest Helm 값 | `JS_REPLICAS=3` 수동 설정, `JS_MAX_BYTES=5GiB`, `JS_MAX_AGE=6h` (live NATS는 `Interest`/`6GiB`/`DiscardOld`/`6h`/`R3`) | `site-a.yaml`에 `Interest`/`6GiB`/`DiscardOld`/`6h`/`R3`, quarantine R3, `NATS_DONT_RANDOMIZE=true` 반영 |
| Dashboard / portal | Dashboard NodePort `30081`과 `portalWeb` 수동 적용. Helm 릴리스에는 반영되지 않음 | `site-a.yaml`에 NodePort `30081`, `site-a-portal.yaml`에 `portalWeb` 설정 |
| Node selector | 기존 control 배치에 `role: control` 사용 | Site A values의 해당 앱 배치에 `jammy.io/role: app` 사용. 일부 워크로드는 `role: ingest` 사용 |
| 모니터링 | `monitoring` namespace 직접 수집 전환(`jammy-exp-obs` 제거) | `site-a.yaml`, `site-b.yaml` 모두 `monitoringNamespace: monitoring` |

수동 설정과 리소스를 Helm 관리로 편입하기 전에 `helm upgrade`를 하면 운영 설정이 되돌아갈 수 있다. Task 12 롤아웃은 이 편입부터 진행한다. [Site A values](https://github.com/cloud4-final/jammy-k8s/blob/main/deploy/helm/site-values/site-a.yaml) · [Site A portal values](https://github.com/cloud4-final/jammy-k8s/blob/main/deploy/helm/site-values/site-a-portal.yaml)

## 6. 남은 일

1. **Task 12** — 수동 설정과 리소스를 Helm 관리로 편입한 뒤 운영 롤아웃을 진행한다.
2. **Task 8** — 운영 Patroni 작업을 재개한다. 작업 도구와 격리 시험 근거는 열린 PR #59에 있다.
3. **Task 13** — 최종 장애 훈련을 진행하고 `raw-a1`, `raw-a2`의 `discard: old`를 원복한다.
4. **Site B 선행 작업** — 미배포 앱, S3 Secret, AWS 자격 증명, PriorityClass와 JetStream 구성을 준비한다.
5. **`wg-aws`와 lease** — `wg-aws`를 복구하고 사이트 간 쓰기 가드를 적용한다.
6. **장애 감지 자동화** — 자동 감지에서 사이트 전환으로 이어지는 운영 절차는 별도 설계 범위다(`ops/dr` 스크립트는 2026-12-08 정리로 삭제됨).
7. **백업** — 외부 사이트 사본을 확보하고 복원 여부를 검증한다.
8. **2026-12-08 정리 반영** — `plantsim` 제거(A·B live 삭제 및 `site-a.yaml`/`site-b.yaml` `plantsim.enabled: false`), `archiver` S3 재시도 수정 digest 반영, 실험 DB(`jammy_exp`, role `jammy_exp`/`jammy_exp_mon`) 및 HMAC `site-lab` 삭제, 모니터링 직접 수집 전환(`monitoring` namespace, `jammy-exp-obs` 제거)을 완료했다. `vpp-rx-test`는 별도 소유자 범위다.

## 7. 어디서 확인하나

```sh
kubectl get ns
kubectl -n jammy get deploy -o wide
pgbackrest --stanza=jammy info
nats stream ls
```

- Task별 시험 기록은 [`ops/evidence/2026-12-05/`](https://github.com/cloud4-final/jammy-k8s/tree/9cbd337b3491c4bb63684f0bf6b5e78828367b1d/ops/evidence/2026-12-05)의 `task-NN/`에서, Task 14 시험 자산 SQL 검증 기록은 [`ops/evidence/2026-12-06/task-14/`](https://github.com/cloud4-final/jammy-k8s/tree/9cbd337b3491c4bb63684f0bf6b5e78828367b1d/ops/evidence/2026-12-06/task-14)에서 확인한다(삭제 전 커밋 `9cbd337`). Task 14의 운영 흐름과 최신 서버 상태는 전달된 운영 점검 결과를 반영했다.
- 현재 Kubernetes 운영 범위는 기본 Helm 배포와 사이트별 운영 values다. 삭제된 `ops/dr` 전환·복귀 절차와 시험 스크립트는 기준 커밋 `ecf17a3`에서 열람할 수 있다. 현행 k3s 설정(`node-monitor-grace-period=20s`)은 jammy-k8s [`docs/backend/STATUS.md`](https://github.com/cloud4-final/jammy-k8s/blob/main/docs/backend/STATUS.md)의 "저장소 밖에서 설정된 값"을 본다. 삭제된 적용·원복 절차와 스크립트는 커밋 `ea27dac`의 [`ops/k3s/README.md`](https://github.com/cloud4-final/jammy-k8s/blob/ea27dac7813ef4f28381975949e1a2f765355f95/ops/k3s/README.md)에서 열람할 수 있다.
- 작업 이력은 PR #40~#59를 본다. [PR #40](https://github.com/cloud4-final/jammy-application/pull/40) · [HA/DR 통합 #56](https://github.com/cloud4-final/jammy-application/pull/56) · [Task 14 운영 설정 #57](https://github.com/cloud4-final/jammy-application/pull/57) · [portal-web 이미지 #58](https://github.com/cloud4-final/jammy-application/pull/58) · [Patroni #59](https://github.com/cloud4-final/jammy-application/pull/59)

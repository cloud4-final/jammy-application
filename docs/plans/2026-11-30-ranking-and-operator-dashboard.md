# 순번표 기반 감축 배분과 운영자 대시보드 구현 계획

> 당시 구현 계획을 기록한 문서다. 현재 Go 빌드·검증 절차는 [README](../../README.md)를 따른다.

- 작성일: 2026-11-30
- 기준 commit: `f338ef0` (branch `YangJunMan/ranking-dashboard`)
- 구현 담당: Codex worker (이 worktree에서 구현). 이 문서는 계획만 담는다.
- 전달 방식: 사용자 리뷰 PR → `main` merge 후 CI가 발행한 이미지를 namespace `jammy-exp`에 배포. worker는 push, PR 생성, 배포를 하지 않는다.

## 0. 확정된 결정 (재논의 대상 아님)

1. 배분 방식은 설정으로 선택한다. 기존 비례 배분(`proportional`)이 기본값이다. 순번표 모드(`ranking`)를 추가한다. 순번표 모드에서는 순번 순서대로 각 발전소의 현재 출력 전체를 감축량으로 배정하고, 마지막 발전소만 부분 배정한다. 이상 상태 발전소는 제외한다.
2. 대시보드 v1은 조회 화면과 지시 입력 버튼만 제공한다. 지도는 없다.
3. 작업 저장소는 `jammy-application`이다.

## 1. 가정

코드를 읽고 세운 가정이다. 틀리면 구현 전에 coordinator에게 묻는다.

- A1. "현재 출력"은 기존 `_allocate`와 같은 정의를 쓴다. `jammy.latest_state.primary_value`(solar)이며, `event_time`이 `ALLOCATION_STATE_MAX_AGE`(기본 `120s`)보다 오래되었거나 행이 없으면 0이다. 음수는 0으로 본다.
- A2. "누적 감축량"은 `status = 'acked'`인 `jammy.commands.reduction_kw`의 합(지시 kW 합)이다. kWh 적분이나 계측 기반 값이 아니다. (Q1 참조)
- A3. 순번표 대상은 기존 배분과 같이 `jammy.assets.profile = 'solar'`인 자산만이다.
- A4. "감축되었다"는 해당 발전소의 command가 `acked`가 된 것을 뜻한다. `timeout`, `error`, `stale_epoch`는 감축으로 보지 않으므로 순번이 뒤로 밀리지 않는다.
- A5. 순번표 계산과 기록은 dispatcher(제어 앱)가 leader lock과 활성 lease 아래에서만 한다. 대시보드는 기록된 표를 읽기만 한다.
- A6. 대시보드는 새 서비스 `apps/operator-dashboard`로 만든다. `portal-publisher`는 tenant용 S3 JSON을 분 단위로 내보내는 서비스이고 쓰기 경로가 없으므로 재사용하지 않고 변경하지 않는다.
- A7. 대시보드의 지시 입력은 반드시 기존 `instruction-api`의 `POST /v1/instructions`를 HMAC 서명 요청으로 호출한다. 대시보드는 `jammy.instructions`에 직접 쓰지 않는다. 따라서 body hash 검증, 멱등성(`200 existing`), `409 conflict` 동작이 그대로 유지된다.
- A8. CI는 `main` push에서만 이미지를 GHCR에 발행한다(`publish` job). PR에서는 build와 scan만 한다. 이번 변경은 `contracts/`를 건드리므로 `shared` 필터가 켜져서 모든 서비스 이미지가 같은 `<version>-<sha7>` 태그로 발행된다. `global.image.tag` 하나로 전체 배포가 가능하다.
- A9. `jammy-exp`에는 기존 차트 구조로 설치된 release가 있거나 새로 설치한다. Secret 준비와 `helm upgrade`는 사용자가 한다.

## 2. 현재 코드에서 지켜야 할 안전 속성

`apps/dispatcher/src/dispatcher/commands.py` 기준이다. 변경 후에도 모두 유지한다.

| 속성 | 현재 구현 | 이번 변경의 처리 |
| --- | --- | --- |
| Leader lock | `Leader.try_acquire()`의 `pg_try_advisory_lock`, 모든 쓰기는 `leader.transaction()` | 순번표 갱신, 배분, 제외 기록 모두 `leader.transaction()` 또는 `_claim`의 같은 transaction 안에서만 실행한다. |
| Generation | `jammy.leader_generation` 증가값을 command에 기록하고 `_send` 전후로 비교 | 변경 없음. 새 쓰기 경로는 generation을 바꾸지 않는다. |
| Lease epoch | `active_lease()`가 활성일 때만 `dispatch_one`, `expire`, `check_compliance` 실행 | 순번표 갱신도 같은 `lease_active` 분기 안에서만 실행한다. |
| command_id 재사용 | 배분은 `status='accepted'`일 때 한 번만 실행되고 같은 transaction에서 `dispatching`으로 바뀐다. 이후 failover 시 `pending` command를 같은 `command_id`로 재전송 | 순번표 모드도 `_allocate` 안에서만 배분한다. `dispatching` 재개 시 재배분하지 않는다. `INSERT ... ON CONFLICT (instruction_id, asset_id) DO NOTHING` 유지. |
| 배분 원자성 | `_allocate` + 상태 변경이 `_claim`의 한 transaction | 순번표 갱신, 순번 조회, command 삽입, 제외 기록, `allocation_mode` 기록, 상태 변경을 같은 transaction에서 실행한다. |

## 3. 데이터 모델과 migration

새 파일 `contracts/db/migrations/0004_curtailment_ranking.up.sql`과 `.down.sql`을 만든다. 기존 migration은 수정하지 않는다.

### 3.1 up

```sql
CREATE TABLE jammy.curtailment_ranking (
    asset_id text PRIMARY KEY,
    rank_order integer CHECK (rank_order >= 1),          -- 정상 자산만 1..N, 이상 자산은 NULL
    cumulative_reduction_kw numeric(14,3) NOT NULL DEFAULT 0,
    last_curtailed_round_at timestamptz,                  -- 마지막으로 acked된 지시의 received_at
    last_acked_at timestamptz,                            -- 표시용 마지막 ACK 시각
    abnormal text[] NOT NULL DEFAULT '{}' CHECK (
        abnormal <@ ARRAY['no_telemetry','over_capacity','drop','command_failed']::text[]
    ),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((rank_order IS NULL) = (cardinality(abnormal) > 0))
);

CREATE TABLE jammy.allocation_exclusions (
    instruction_id text NOT NULL REFERENCES jammy.instructions (instruction_id),
    asset_id text NOT NULL,
    reasons text[] NOT NULL CHECK (cardinality(reasons) > 0),
    PRIMARY KEY (instruction_id, asset_id)
);

ALTER TABLE jammy.instructions
    ADD COLUMN allocation_mode text CHECK (allocation_mode IN ('proportional', 'ranking'));
```

- `allocation_mode`는 nullable이다. 기존 행과 아직 배분되지 않은 `accepted` 행은 NULL이다. dispatcher가 `dispatching`으로 바꿀 때 기록한다.
- `allocation_exclusions`는 순번표 모드에서 배분 시점에 이상 상태로 제외된 발전소와 사유를 기록한다. 대시보드의 "보류 사유"를 과거 지시에 대해서도 정확히 보여주기 위한 최소 기록이다.
- 인덱스는 추가하지 않는다. 자산 수가 수십~수백 개 규모라는 가정이다. `commands`의 집계는 `asset_id`, `status` 조건으로 전체 scan이 된다. (Q7 참조)

### 3.2 down

```sql
ALTER TABLE jammy.instructions DROP COLUMN allocation_mode;
DROP TABLE jammy.allocation_exclusions;
DROP TABLE jammy.curtailment_ranking;
```

### 3.3 영향받는 기존 테스트

- `apps/dispatcher/tests/test_dispatch.py`의 `dsn` fixture `TRUNCATE` 목록에 `jammy.allocation_exclusions`와 `jammy.curtailment_ranking`, `jammy.incidents`를 추가한다. FK 때문에 `allocation_exclusions`가 없으면 `TRUNCATE jammy.instructions`가 실패한다.
- `make migrations-check`는 `up`, `down -all`, `up` 순서로 실행하므로 down이 정확해야 한다.

## 4. 순번표 규칙

### 4.1 이상 상태(abnormal) 정의

기존 데이터만 사용한다. 판단 시각은 갱신 SQL의 `now()`이다. `lookback`은 새 설정 `RANKING_ABNORMAL_LOOKBACK`(기본 `15m`)이고, `max_age`는 기존 `ALLOCATION_STATE_MAX_AGE`이다.

| 사유 코드 | 조건 | 데이터 |
| --- | --- | --- |
| `no_telemetry` | solar `latest_state` 행이 없거나 `event_time < now() - max_age` | `jammy.latest_state` |
| `over_capacity` | `kind = 'over_capacity'`이고 `window_end > now() - lookback`인 incident 존재 | `jammy.incidents` (processor가 `capacity_kw × 1.1` 초과 시 기록) |
| `drop` | `kind = 'drop'`이고 `window_end > now() - lookback`인 incident가 있고, 그 incident 구간 `[window_start, window_end)`과 겹치는 `[valid_from, valid_until)`의 지시에 대해 해당 자산 command가 `acked`인 경우가 없음 | `jammy.incidents`, `jammy.commands`, `jammy.instructions` |
| `command_failed` | 해당 자산에서 `sent_at`이 가장 최근인 command의 `sent_at > now() - lookback`이고 `status IN ('timeout','error')` | `jammy.commands` |

- `drop`의 예외 조건은 우리 감축 때문에 출력이 떨어진 경우를 이상으로 오판하지 않기 위한 것이다.
- `stale_epoch`는 fencing 결과이지 발전소 고장이 아니므로 `command_failed`에 넣지 않는다.
- `command_failed`와 incident 기반 사유는 `lookback`이 지나면 자동 해제된다. 제외된 발전소는 command를 받지 않으므로 해제 조건이 없으면 영구 제외된다. 이 때문에 시간 제한을 둔다.
- `compliance.verdict = 'not_met'`는 이상 상태로 보지 않는다. 대시보드에 미이행으로만 표시한다. (Q3 참조)
- 한 자산이 여러 사유에 해당하면 `abnormal` 배열에 모두 넣는다. 배열 순서는 위 표 순서로 고정한다.

### 4.2 정렬 순서와 tie-break

정상 자산(`cardinality(abnormal) = 0`)에만 `rank_order`를 1부터 부여한다. 정렬 키는 다음 순서다.

1. `last_curtailed_round_at ASC NULLS FIRST`: 한 번도 감축되지 않은 발전소가 맨 앞이다. 감축된 발전소는 맨 뒤로 간다. 같은 지시에서 감축된 발전소는 같은 값을 가진다.
2. `cumulative_reduction_kw ASC`: 같은 라운드(또는 둘 다 미감축)라면 누적 감축량이 작은 발전소가 앞이다.
3. `asset_id ASC` (`COLLATE "C"`): 최종 결정적 tie-break.

정의:

- `last_curtailed_round_at = max(i.received_at)` over `commands c JOIN instructions i` where `c.status = 'acked'` and `c.asset_id = 자산`.
- `cumulative_reduction_kw = coalesce(sum(c.reduction_kw) FILTER (WHERE c.status = 'acked'), 0)`.
- `last_acked_at = max(c.acked_at)` (정렬에 쓰지 않음, 표시용).

이상 자산은 `rank_order = NULL`이다. 대시보드는 정상 자산을 `rank_order` 순으로, 그 뒤에 이상 자산을 `asset_id` 순으로 보여준다.

라운드 키에 `acked_at`이 아니라 지시의 `received_at`을 쓰는 이유: `acked_at`은 command마다 달라서 누적 감축량이 tie-break로 작동할 일이 사실상 없다. 지시 단위로 묶어야 "감축된 발전소는 뒤로"와 "누적 감축량 고려"가 둘 다 의미를 가진다. (Q2 참조)

### 4.3 기록(갱신) 방식

새 모듈 `apps/dispatcher/src/dispatcher/ranking.py`에 `async def refresh_ranking(conn_or_cursor, *, state_max_age: int, abnormal_lookback: int) -> None`을 둔다. SQL 한 번으로 다음을 수행한다.

1. 위 정의대로 모든 solar 자산의 값을 계산한다(`row_number() OVER (ORDER BY ...)`, 정상 자산만).
2. `INSERT ... ON CONFLICT (asset_id) DO UPDATE SET ..., updated_at = now() WHERE (기존 값) IS DISTINCT FROM (새 값)`으로 바뀐 행만 쓴다. 매초 호출해도 변화가 없으면 쓰기가 없다.
3. `DELETE FROM jammy.curtailment_ranking WHERE asset_id NOT IN (solar 자산)`으로 사라진 자산을 지운다.

호출 위치는 두 곳이다.

- `main.serve` 루프: `lease_active`일 때 `dispatcher.expire()` 다음에 `dispatcher.refresh_ranking()`을 호출한다. 배분 모드와 무관하게 항상 실행한다. 대시보드가 비례 모드에서도 순번표를 보여야 하기 때문이다. 내부에서 `leader.transaction()`을 쓴다.
- `Dispatcher._allocate`(순번표 모드만): 배분 직전에 같은 cursor로 `refresh_ranking`을 호출해서 최신 상태로 배분한다.

## 5. 배분 알고리즘

### 5.1 설정

`apps/dispatcher/src/dispatcher/main.py`에서 읽고 `Dispatcher` 생성자에 넘긴다.

| 변수 | 기본값 | 검증 |
| --- | --- | --- |
| `ALLOCATION_MODE` | `proportional` | `proportional` 또는 `ranking`. 그 외는 `ConfigError("ALLOCATION_MODE must be proportional or ranking")` |
| `RANKING_ABNORMAL_LOOKBACK` | `15m` | `env_duration`(기존 duration 문법) |

### 5.2 순수 함수

`apps/dispatcher/src/dispatcher/allocate.py`에 추가한다. 기존 `allocate`는 바꾸지 않는다.

```python
def allocate_ranked(
    target_kw: Decimal,
    ranked: list[tuple[str, Decimal]],   # 이미 rank_order 순으로 정렬됨, 이상 자산 제외됨
) -> tuple[dict[str, Decimal], str]:
```

- 기존과 같이 정수 milli-kW로 계산한다. `capacity = int(max(power, 0) * 1000)`.
- 순서대로 `take = min(capacity, remaining)`을 배정하고 `remaining -= take`. `remaining == 0`이면 이후 자산은 0이다.
- 반환 dict에는 입력 자산 전부를 넣는다(기존 `allocate`와 같은 모양). 호출부가 `reduction > 0`만 command로 만든다.
- status: 합계가 목표와 같으면 `dispatched`, 모자라면 `partially_dispatched`. 목표가 0보다 크고 총 출력이 0이면 `partially_dispatched`. 기존 `allocate`의 status 규칙과 같다.
- 출력 0인 정상 자산은 정상 순번을 유지하지만 배정량은 0이다(실제로는 `no_telemetry`가 아니면서 출력 0인 경우, 예: 야간).

### 5.3 `_allocate` 변경

```text
if self.allocation_mode == "ranking":
    refresh_ranking(cursor, ...)
    SELECT r.asset_id, r.rank_order, r.abnormal, <A1의 power 식>
    FROM jammy.curtailment_ranking r
    LEFT JOIN jammy.latest_state s ON s.routing_key = r.asset_id AND s.profile = 'solar'
    WHERE (%s::text[] IS NULL OR r.asset_id = ANY(%s::text[]))
    ORDER BY r.rank_order NULLS LAST, r.asset_id COLLATE "C"
    정상 → allocate_ranked
    이상 → INSERT INTO jammy.allocation_exclusions ... ON CONFLICT DO NOTHING
else:
    기존 SQL + allocate (변경 없음)
command INSERT (기존 SQL 그대로)
```

`_claim`의 상태 변경 SQL을 `SET status = 'dispatching', allocation_mode = %s`로 바꾼다. `routing_keys` 필터는 두 모드에서 같은 의미다.

## 6. 운영자 대시보드

### 6.1 구성

새 Python workspace member `apps/operator-dashboard`, package `operator_dashboard`. 구조는 `apps/instruction-api`를 따른다.

```text
apps/operator-dashboard/
  Dockerfile
  README.md
  pyproject.toml          # fastapi, uvicorn, psycopg[binary], psycopg-pool, httpx, jammy-common (instruction-api와 같은 버전)
  src/operator_dashboard/
    main.py               # create_app, serve, main (instruction-api 패턴, AdminServer, HeaderTimeoutProtocol)
    auth.py               # Basic auth, CSRF 검사
    queries.py            # 읽기 전용 SQL
    submit.py             # 서명과 instruction-api 호출
    static/index.html, static/app.js, static/app.css
  tests/
    test_auth.py, test_queries.py, test_submit.py, test_app.py
```

- UI는 build 단계 없는 정적 HTML과 vanilla JS다. 외부 CDN을 쓰지 않는다. 그래프는 inline SVG polyline으로 그린다.
- 공개 포트 8080(`HTTP_PORT`), admin 9090(`/livez`, `/readyz`의 `postgres` 검사, `/metrics`).
- 새 metric은 추가하지 않는다.

### 6.2 접근 제어

| 항목 | 설계 |
| --- | --- |
| 사용자 인증 | 모든 경로(`/`, `/static/*`, `/api/*`)에 HTTP Basic auth를 요구한다. 사용자 파일은 `DASHBOARD_USERS_FILE`(JSON `{"user": "password"}`)이다. `hmac.compare_digest`로 비교하고, 없는 사용자도 dummy 값과 비교한다. 실패 시 `401`과 `WWW-Authenticate: Basic realm="jammy-dashboard"`를 반환한다. |
| CSRF | `POST /api/instructions`는 `Content-Type: application/json`만 받는다. 그 외는 `415`를 반환한다. `Origin` header가 있으면 요청의 `Host`와 같아야 하며, 다르면 `403`을 반환한다. CORS header는 내보내지 않는다. 따라서 다른 origin의 JSON POST는 preflight에서 막힌다. |
| 응답 header | `Content-Security-Policy: default-src 'self'; frame-ancestors 'none'`, `X-Content-Type-Options: nosniff`, `/api/*`는 `Cache-Control: no-store`. |
| 네트워크 노출 | 기본 Service는 ClusterIP다. 접속은 `kubectl -n jammy-exp port-forward svc/<release>-operator-dashboard 8080:8080`으로 한다. Kubernetes RBAC이 1차 접근 제어이고 Basic auth가 2차다. port-forward는 API server TLS 터널을 쓰므로 Basic auth 자격 증명이 평문 네트워크에 나가지 않는다. NodePort는 차트상 가능하지만 TLS가 없으므로 권장하지 않는다. (Q4 참조) |
| DB 권한 | 모든 읽기 transaction을 `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY`로 연다(`instruction_api.repo.detail`과 같은 방식). v1은 플랫폼 Secret의 `DATABASE_URL`을 그대로 쓴다. (Q5 참조) |

### 6.3 서명 비밀값의 위치

- 대시보드용 HMAC key를 따로 둔다. 키 ID는 `dashboard`로 고정(검토 결정 R10), 비밀값은 `DASHBOARD_HMAC_SECRET`이다. 비밀값은 `jammy_common.config.env`로 읽으며 `DASHBOARD_HMAC_SECRET_FILE`을 우선한다.
- Kubernetes에서는 플랫폼 Secret(`global.existingSecret`)의 새 키 `DASHBOARD_HMAC_SECRET`을 대시보드 Pod에만 파일 `/var/run/jammy/dashboard/hmac-secret`으로 마운트한다. 환경 변수로 값을 넣지 않는다.
- 운영자는 같은 비밀값을 기존 `HMAC_KEYS` JSON에 `"dashboard": "<secret>"` 항목으로 추가한다. instruction-api는 지금처럼 `HMAC_KEYS` 전체를 받고, 대시보드는 자기 키 하나만 받는다. 대시보드 Pod에는 `HMAC_KEYS`를 마운트하지 않는다.
- instruction-api 코드와 인증 규칙은 바꾸지 않는다. 대시보드 키는 다른 키와 같은 검증(timestamp skew, exact body, path)을 거친다. 키를 회수하려면 `HMAC_KEYS`에서 `dashboard` 항목을 지운다.
- 서명은 서버에서만 한다. 브라우저는 서명 header, 키 ID, 비밀값을 받지 않는다. 대시보드는 instruction-api 응답의 status code와 JSON body만 전달한다. upstream 응답 header는 전달하지 않는다.
- 서명 함수는 `operator_dashboard/submit.py`에 `sign(secret, ts, method, path, body)`로 둔다. instruction-api의 함수를 import하지 않는다(서비스 간 package 의존 금지, `test_backend_workflow.py`가 Dockerfile 교차 복사를 막고 있음). 대신 `contracts/testdata/hmac_cases.json` 벡터로 같은 결과임을 테스트한다.

### 6.4 HTTP API (대시보드 내부, 브라우저 전용)

kW 값은 instruction-api와 같이 소수 셋째 자리 문자열이다. 시간은 RFC 3339 UTC이다. 이 API는 대시보드 내부용이므로 `contracts/openapi`에 추가하지 않는다. (Q8 참조)

| Method, path | 내용 | 주요 SQL 원천 |
| --- | --- | --- |
| `GET /` | `static/index.html` | |
| `GET /api/overview` | 총 출력(fresh solar `latest_state` 합), 발전소 수, 정상/이상 수, 사유별 이상 수, 상태별 지시 수(최근 24시간 `received_at`), 최근 60분 총 출력 분 단위 series(`summary_1m` 분별 `sum/count` 합) | `latest_state`, `curtailment_ranking`, `instructions`, `summary_1m` |
| `GET /api/instructions?limit=50` | 최근 지시 목록: `instruction_id`, `status`, `allocation_mode`, `target_reduction_kw`, `valid_from`, `valid_until`, `received_at`, `dispatched_kw`(acked 합), `observed_reduction_kw`(compliance 합, 없으면 null). `limit`은 1~200 | `instructions`, `commands`, `compliance` |
| `GET /api/instructions/{id}` | 위 항목과 command별 `asset_id`, `reduction_kw`, `status`, `sent_at`, `acked_at`, compliance `expected_kw`, `observed_reduction_kw`, `verdict`, 제외 목록 `allocation_exclusions` | 같음 |
| `GET /api/ranking` | 순번표 전체: `rank_order`, `asset_id`, `tenant_id`, `capacity_kw`, 현재 출력, `cumulative_reduction_kw`, `last_curtailed_round_at`, `last_acked_at`, `abnormal`, `updated_at` | `curtailment_ranking`, `assets`, `latest_state` |
| `GET /api/anomalies?minutes=60` | 최근 incident 목록(`kind`, `routing_key`, `window_start`, `window_end`, `details`). `minutes`는 1~1440 | `incidents` |
| `GET /api/plants/{asset_id}?instruction_id=` | 발전소 상세: 기본 정보, 순번표 행, 출력 series, command 이력(최근 50개, 지시 정보 포함), 선택 지시의 적용 구간 계측, 사유 | `assets`, `curtailment_ranking`, `summary_1m`, `commands`, `instructions`, `compliance`, `allocation_exclusions` |
| `POST /api/instructions` | body `{instruction_id, target_reduction_kw, valid_from, valid_until, routing_keys?}`. `jammy_common.instructions.Instruction`으로 먼저 검증하고 실패하면 `422`를 반환한다. 통과하면 받은 원문 bytes를 그대로 서명해서 `INSTRUCTION_API_URL` + `/v1/instructions`로 보낸다. 응답 status와 JSON body를 전달한다. upstream 연결 실패나 timeout(5초)은 `502` problem JSON이다. | instruction-api |

발전소 상세의 출력 series:

- `instruction_id`가 없으면 최근 60분 `summary_1m` 분별 평균(`sum/count`)이다.
- 있으면 `[date_trunc('minute', valid_from) - 10분, least(valid_until + 10분, now())]` 구간이다. 응답에 compliance 기준 분(`valid_from` 분 - 1분)과 관측 분(compliance.py의 `observed` 계산과 같은 식, `COMPLIANCE_GRACE_SECONDS`는 대시보드 env로 받으며 기본 120)을 표시한다. 이 값이 "적용 구간 계측"이다.

발전소-지시 쌍의 사유(`reason`)는 다음 순서로 첫 해당 항목을 쓴다.

| 조건 | 코드 | 화면 문구 |
| --- | --- | --- |
| `allocation_exclusions` 행 존재 | `excluded` + `reasons` | 보류: 이상 상태로 제외 (사유 목록) |
| 지시 `accepted` (대상 발전소) | `awaiting_allocation` | 보류: 배분 대기 |
| command 없음, `allocation_mode = 'ranking'` | `not_reached` | 보류: 순번 도달 전에 목표 충족 |
| command 없음, 그 외 | `no_allocation` | 배분 없음(출력 0 또는 대상 아님) |
| command `pending` | `pending` | 보류: 전송 대기 |
| command `stale_epoch` | `stale_epoch` | 미이행: lease epoch 만료로 거부 |
| command `timeout` / `error` | `timeout` / `error` | 미이행: 발전소 무응답 / 오류 |
| compliance `not_met` | `not_met` | 미이행: 관측 감축량 부족 |
| compliance `no_data` | `no_data` | 미이행: 계측 없음 |
| command `acked`, compliance 없음 | `awaiting_compliance` | ACK 완료, 판정 대기 |
| compliance `met` | `met` | 이행 |

### 6.5 UI

한 페이지에 hash route 세 개를 둔다. 10초마다 현재 화면 API를 다시 읽는다.

- `#/` 개요:
  - 상단 KPI: 총 출력(kW)과 60분 SVG 그래프, 정상/이상 발전소 수, 상태별 지시 수(`accepted`, `dispatching`, `dispatched`, `partially_dispatched`, `expired` 다섯 개 고정 표시).
  - 지시 입력 폼: 목표 kW, 시작, 종료, 선택 routing_keys(쉼표 구분). 폼을 열 때 `crypto.randomUUID()`로 `instruction_id`를 만들고, 같은 폼에서 재전송하면 같은 ID를 쓴다(중복 클릭 시 `200 existing`). 제출 전 확인 대화상자를 띄운다. 결과로 receipt 또는 problem `title`을 보여준다.
  - 지시 목록 표: 상태 badge, 목표 대비 배정(acked) 대비 관측 감축량.
  - 이상 유형: 사유별 개수(`no_telemetry`, `over_capacity`, `drop`, `command_failed`)와 최근 incident 목록.
  - 순번표 표.
- `#/instructions/{id}`: 지시 상세, command별 상태, ACK 시각, compliance, 제외 목록, 각 발전소 상세 링크.
- `#/plants/{asset_id}[?instruction_id=]`: 출력 그래프, command 이력, ACK, 적용 구간 계측, 사유.

화면 문구는 한국어, 상태 코드는 원문 그대로 함께 표시한다. 사용자 입력과 DB 문자열은 `textContent`로만 넣는다(`innerHTML` 금지).

### 6.6 설정

| 변수 | 기본값 | 필수 | 용도 |
| --- | --- | --- | --- |
| `DASHBOARD_USERS_FILE` | — | 예 | Basic auth 사용자 JSON 경로 |
| `DASHBOARD_HMAC_SECRET` / `_FILE` | — | 예 | 서명 비밀값 |
| `INSTRUCTION_API_URL` | — | 예 | instruction-api base URL. 차트가 설정한다. |
| `COMPLIANCE_GRACE_SECONDS` | `120` | 아니오 | 관측 분 표시용. dispatcher와 같은 값으로 둔다. |
| 공통 | `SITE_ID`, `DATABASE_URL`, `HTTP_PORT`, `ADMIN_PORT` 등 | | `contracts/ENV.md` 공통 항목 |

`main()`은 `CommonConfig.from_env()` 다음에 `DASHBOARD_USERS_FILE`을 먼저 읽는다. 그래서 CI smoke test(`SITE_ID`만 설정)가 `DASHBOARD_USERS_FILE is required` 한 줄로 종료 코드 1을 낸다. 이는 기존 smoke 정규식과 맞는다.

## 7. Helm, CI, 문서 변경

### 7.1 Helm (`deploy/helm/jammy-platform`)

- `values.yaml`: `operator-dashboard` 블록을 추가한다. `enabled: false`, `replicas: 1`, `service: {type: ClusterIP}`, resources는 portal-publisher와 같게, `nodeSelector: {}`, `tolerations: []`, `env: {}`. 기본 비활성이므로 기존 설치는 새 Secret 키 없이 그대로 동작한다.
- `values-mvp.yaml`: `operator-dashboard: {nodeSelector: {role: main}}`. `values-split.yaml`: 다른 control workload와 같은 nodeSelector와 toleration을 쓴다(파일의 dispatcher 설정을 따라 한다).
- `values.schema.json`: `"operator-dashboard"`를 `app` + `service` 정의로 추가한다.
- `_helpers.tpl`:
  - `jammy.serviceCapabilities`에 `"operator-dashboard" (dict "database" true "http" true "dashboard" true)`를 추가한다.
  - `jammy.workload`에서 `dashboard`이면 `INSTRUCTION_API_URL = http://<jammy.name instruction-api>:8080`, `DASHBOARD_USERS_FILE=/var/run/jammy/dashboard/users.json`, `DASHBOARD_HMAC_SECRET_FILE=/var/run/jammy/dashboard/hmac-secret`를 설정한다. `instruction-api.enabled`가 false이면 `fail "operator-dashboard requires instruction-api"`.
  - volume `dashboard`: `global.existingSecret`에서 `DASHBOARD_USERS → users.json`, `DASHBOARD_HMAC_SECRET → hmac-secret`. mount는 `readOnly: true`.
  - `jammy.validateSecretEnv` 목록에 `DASHBOARD_USERS`, `DASHBOARD_HMAC_SECRET`를 추가해서 `env` map으로 비밀값을 넣지 못하게 한다.
  - dispatcher 검증에 `ALLOCATION_MODE`가 설정된 경우 `proportional`/`ranking`만 허용하는 `fail`을 추가한다(LEASE_MODE 검증과 같은 방식).
- `templates/deployment-app.yaml`, `service.yaml`, `pdb.yaml`의 서비스 목록에 `"operator-dashboard"`를 추가한다.
- NetworkPolicy는 바꾸지 않는다. 기존 규칙이 `http` 포트 ingress를 이미 허용한다.
- 새 테스트 `tests/dashboard_test.yaml`(6.7의 T10 참조).

### 7.2 CI (`.github/workflows/backend.yml`)

- `Discover service Dockerfiles` 목록에 `operator-dashboard:apps/operator-dashboard/Dockerfile`.
- paths filter에 `operator-dashboard: 'apps/operator-dashboard/**'`.
- `py` matrix에 `{package: operator-dashboard, dir: apps/operator-dashboard}`.
- `Lint and test`의 `member_dir` 목록에 `apps/operator-dashboard`.
- smoke test의 `case` 목록에 `operator-dashboard`를 추가한다(config error 한 줄 경로).
- `scripts/tests/test_backend_workflow.py`: full service 수 11 → 12, Dockerfile 패턴 검사 목록에 `operator-dashboard`.
- `Makefile` `py-test` 목록에 `"operator-dashboard:apps/operator-dashboard"`.
- `uv.lock`: `uv lock`으로 갱신한다.
- 이미지 이름은 `ghcr.io/cloud4-final/jammy-application/operator-dashboard`이다. 발행은 `main` merge 후 기존 `publish` job이 한다.

### 7.3 문서

- `contracts/ENV.md`: dispatcher 표에 `ALLOCATION_MODE`, `RANKING_ABNORMAL_LOOKBACK`. 새 `## operator-dashboard` 절.
- `apps/dispatcher/README.md`: 배분 모드와 순번표 규칙 요약(이 문서 4절 링크).
- `apps/operator-dashboard/README.md`: 실행, 테스트, 설정, 접근 방법.
- `deploy/helm/jammy-platform/README.md`, `docs/backend/HANDOVER.md` Secret 표: 대시보드 활성 시 필요한 `DASHBOARD_USERS`, `DASHBOARD_HMAC_SECRET`와 `HMAC_KEYS`에 `dashboard` 항목을 추가하는 절차.
- Compose(`deploy/compose`)에는 대시보드를 추가하지 않는다. (Q9 참조)

## 8. 작업 순서

각 작업은 테스트를 먼저 작성하고 실패를 확인한 뒤 구현한다. 작업마다 별도 commit을 권장한다(worker는 commit만, push 금지). 모든 명령은 저장소 루트에서 실행한다. Python 테스트는 Docker가 필요하다.

공통 lint: `uvx --python 3.14.10 ruff@0.16.10 check --target-version py314 <dir>`.

### T1. Migration 0004

- 먼저 작성할 테스트: `apps/dispatcher/tests/test_ranking.py`에 schema 검사 테스트 하나(`allocation_mode`에 `'other'` 삽입 시 `CheckViolation`, `curtailment_ranking`에 `rank_order` 있는 이상 행 삽입 시 `CheckViolation`). `test_dispatch.py` fixture `TRUNCATE` 목록 갱신.
- 구현: 3절 SQL.
- 검증: `make migrations-check`, `uv run --package dispatcher pytest apps/dispatcher/tests/test_ranking.py -q`.

### T2. `allocate_ranked` 순수 함수

- 먼저 작성할 테스트: `contracts/testdata/ranking_allocation_cases.json`(기존 `allocation_cases.json`과 같은 모양, 입력은 순번 순서)과 `test_allocate.py`의 `test_ranking_allocation_cases`. 사례:
  - 목표 25, 출력 [a 10, b 20, c 30] → a 10, b 15, c 0, `dispatched`.
  - 목표가 총 출력과 같음 → 전부, `dispatched`.
  - 목표 > 총 출력 → 전부, `partially_dispatched`.
  - 출력 0 또는 음수 자산은 건너뜀.
  - 0.001 단위 반올림 없음(입력 `1.0005`는 `1.000`으로 내림, 기존 `int()` 동작과 같음).
  - 결과가 각 자산 출력을 넘지 않고, 합이 `min(target, total)`이라는 속성 테스트.
- 검증: `uv run --package dispatcher pytest apps/dispatcher/tests/test_allocate.py -q`.

### T3. 순번표 갱신 SQL

- 먼저 작성할 테스트(`test_ranking.py`, Postgres container, 기존 fixture 패턴 복사):
  - 미감축 자산이 감축된 자산보다 앞선다.
  - 같은 지시에서 감축된 두 자산은 누적 감축량 오름차순이다.
  - 모든 키가 같으면 `asset_id` 순이다.
  - `timeout`, `error`, `stale_epoch` command는 누적과 라운드에 포함되지 않는다.
  - 각 이상 사유: stale/없는 `latest_state` → `no_telemetry`, lookback 안의 `over_capacity`, 감축 구간과 겹치지 않는 `drop`, 겹치는 `drop`은 이상 아님, 최근 command `timeout` → `command_failed`, lookback 밖이면 해제, 최근 command가 `stale_epoch`이면 이상 아님.
  - 이상 자산은 `rank_order IS NULL`이고 정상 자산 번호는 1부터 빈틈 없다.
  - 두 번 연속 호출 시 값이 같으면 `updated_at`이 바뀌지 않는다.
  - 삭제된 solar 자산 행이 지워진다. synth 자산은 포함되지 않는다.
- 구현: `ranking.py`의 `refresh_ranking`.
- 검증: `uv run --package dispatcher pytest apps/dispatcher/tests/test_ranking.py -q`.

### T4. Dispatcher 연결

- 먼저 작성할 테스트(`test_dispatch.py`에 추가):
  - `test_dispatcher_rejects_invalid_env` parametrize에 `ALLOCATION_MODE=other`, `RANKING_ABNORMAL_LOOKBACK=15`(단위 없음) 추가.
  - 기본 모드: 기존 테스트가 그대로 통과하고 `instructions.allocation_mode = 'proportional'`.
  - 순번표 모드: 자산 세 개(출력 10, 20, 30), 목표 25 → 순번 1, 2에만 command(10, 15), 순번 3은 command 없음, `allocation_mode='ranking'`.
  - 순번표 모드: 이상 자산은 command가 없고 `allocation_exclusions`에 사유가 기록된다.
  - 순번표 모드: `routing_keys` 필터가 순번 순서를 유지한다.
  - 순번표 모드: 첫 지시 ACK 후 두 번째 지시는 감축되지 않은 자산부터 배분된다(순번 이동 확인).
  - 순번표 모드: 기존 `test_no_duplicate_commands_on_leader_switch`와 같은 시나리오에서 `command_id`가 재사용되고 재배분이 없다.
  - 갱신 호출 조건: leader가 아니거나 lease가 비활성이면 `refresh_ranking`이 호출되지 않는다(`dispatch_one`/`expire`와 같은 분기, mock 또는 행 부재로 확인).
- 구현: `main.py` 설정 읽기, `Dispatcher.__init__`에 `allocation_mode`, `abnormal_lookback` 추가, `refresh_ranking()` method, `_allocate` 분기, `_claim` 상태 SQL.
- 검증: `uv run --package dispatcher pytest apps/dispatcher -q`.

### T5. 대시보드 골격과 인증

- 먼저 작성할 테스트(`test_app.py`, `test_auth.py`):
  - 필수 env 누락 시 `ConfigError` 메시지(`DASHBOARD_USERS_FILE is required`, `DASHBOARD_HMAC_SECRET is required`, `INSTRUCTION_API_URL is required`).
  - 사용자 파일이 빈 객체이거나 잘못된 JSON이면 `ConfigError`.
  - 인증 없음, 틀린 비밀번호, 없는 사용자 → `401`과 `WWW-Authenticate`.
  - 올바른 인증 → `GET /`가 HTML, CSP와 `nosniff` header 포함.
  - `/livez`, `/readyz`는 admin 포트에서만 응답한다.
- 구현: `pyproject.toml`, `main.py`, `auth.py`, 빈 `static/index.html`. workspace에 추가하고 `uv lock`.
- 검증: `uv lock --check` 또는 `uv lock` 후 diff 확인, `uv run --package operator-dashboard pytest apps/operator-dashboard -q`.

### T6. 읽기 API

- 먼저 작성할 테스트(`test_queries.py`, Postgres container, 모든 migration 적용):
  - 총 출력은 fresh solar `latest_state`만 합산한다.
  - 상태별 지시 수는 다섯 상태를 모두 포함하고 없는 상태는 0이다.
  - 지시 목록의 `dispatched_kw`는 acked만, `observed_reduction_kw`는 compliance 합이다.
  - 6.4 사유 표의 각 행을 한 사례씩 검증한다.
  - 발전소 series 구간이 `instruction_id` 유무에 따라 바뀐다.
  - 읽기 transaction에서 쓰기를 시도하면 `ReadOnlySqlTransaction`이 난다(읽기 전용 보장 테스트).
  - `limit`, `minutes` 범위 밖 → `422`. 없는 지시/자산 → `404`.
- 구현: `queries.py`와 `main.py` route.
- 검증: `uv run --package operator-dashboard pytest apps/operator-dashboard -q`.

### T7. 지시 입력 proxy

- 먼저 작성할 테스트(`test_submit.py`):
  - `sign()`이 `contracts/testdata/hmac_cases.json`의 모든 `expected_signature`와 같다.
  - `httpx.MockTransport` upstream이 받은 요청: path `/v1/instructions`, header `X-Jammy-Key-Id=dashboard`, timestamp, 서명이 받은 body bytes로 검증된다. body는 브라우저가 보낸 bytes와 같다.
  - upstream `202`, `200`, `409`, `422` 응답의 status와 body가 그대로 전달된다. 응답 header에 `X-Jammy-*`가 없다.
  - 응답 body와 로그 어디에도 비밀값 문자열이 없다(`caplog`과 response text 검사).
  - 잘못된 body → upstream 호출 없이 `422`.
  - `Content-Type: text/plain` → `415`. 다른 `Origin` → `403`. 인증 없음 → `401`.
  - upstream 연결 실패와 timeout → `502`.
  - 실제 instruction-api 통합 확인: `apps/instruction-api`의 `create_app`을 쓰는 테스트는 package 의존을 만들므로 하지 않는다. 대신 T12의 수동 확인으로 대체한다.
- 구현: `submit.py`, route.
- 검증: 위와 같은 pytest 명령.

### T8. UI

- 먼저 작성할 테스트(`test_app.py`에 추가):
  - `GET /static/app.js`, `/static/app.css`가 인증 후 `200`이고 올바른 content type이다.
  - 정적 파일에 `http://`, `https://` 외부 URL이 없다. `innerHTML`이 없다.
  - 설치된 package에 정적 파일이 포함된다(`importlib.resources.files("operator_dashboard") / "static" / "index.html"` 존재).
- 구현: 6.5 화면.
- 검증: pytest, 그리고 로컬 수동 확인. Postgres와 instruction-api가 필요하므로 `make up-mvp APPS=1`로 스택을 올린 뒤 대시보드를 `uv run --package operator-dashboard python -m operator_dashboard.main`으로 실행한다(`DATABASE_URL`, `INSTRUCTION_API_URL=http://127.0.0.1:18080`, instruction-api 키 파일에 `dashboard` 항목을 추가하고 같은 비밀값을 `DASHBOARD_HMAC_SECRET`로 지정한 뒤, `docker compose --project-directory deploy/compose --profile mvp up --detach --no-deps --force-recreate instruction-api`로 instruction-api를 재시작해 새 키를 읽게 한다). 브라우저에서 화면 세 개와 지시 입력을 확인한다.

### T9. 이미지와 CI

- 먼저 작성할 테스트: `scripts/tests/test_backend_workflow.py` 갱신(12개 서비스, Dockerfile 패턴 목록).
- 구현: `apps/operator-dashboard/Dockerfile`(instruction-api Dockerfile 복사 후 package와 src 경로, label, ENTRYPOINT만 변경), 7.2의 workflow와 Makefile 변경.
- 검증:
  - `uv run --with pytest==9.1.1 pytest scripts/tests/test_backend_workflow.py -q`
  - `go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12 .github/workflows/backend.yml`
  - `docker buildx build --load -t operator-dashboard:ci -f apps/operator-dashboard/Dockerfile .`
  - `docker run --rm --network none -e SITE_ID=ci operator-dashboard:ci` 출력이 `DASHBOARD_USERS_FILE is required` 한 줄이고 종료 코드 1.

### T10. Helm

- 먼저 작성할 테스트(`tests/dashboard_test.yaml`, 기존 suite 형식):
  - 기본값에서 `operator-dashboard` Deployment와 Service가 렌더링되지 않는다.
  - 활성화하면 Deployment 이미지가 `.../operator-dashboard:<tag>`, env에 `INSTRUCTION_API_URL=http://jammy-platform-instruction-api:8080`, `DASHBOARD_*_FILE` 경로가 있다.
  - volume `dashboard`가 `DASHBOARD_USERS`, `DASHBOARD_HMAC_SECRET` 키만 마운트하고 `HMAC_KEYS`는 마운트하지 않는다. `hmac` volume이 없다.
  - Service 기본 type은 ClusterIP다.
  - `instruction-api.enabled=false`와 함께 활성화하면 실패한다.
  - `operator-dashboard.env.DASHBOARD_HMAC_SECRET` 같은 inline 비밀값은 실패한다.
  - `dispatcher.env.ALLOCATION_MODE=other`는 실패하고, `ranking`은 env로 렌더링된다.
- 구현: 7.1.
- 검증: `make helm-test`.

### T11. 문서

- 구현: 7.3.
- 검증: `rg -n "ALLOCATION_MODE|RANKING_ABNORMAL_LOOKBACK|DASHBOARD_" contracts/ENV.md apps deploy docs/backend`로 문서와 코드의 이름이 일치하는지 확인한다.

### T12. 전체 검증

- `make contracts-check`
- `make py-test`
- `make go-test` (Go 코드는 바뀌지 않지만 CI와 같게 확인)
- `make helm-test`
- 로컬 수동 확인(T8 절차): 순번표 모드 dispatcher(`ALLOCATION_MODE=ranking`)로 지시 두 개를 넣어 순번 이동과 마지막 발전소 부분 배정을 대시보드에서 확인한다.
- 결과를 coordinator에게 보고한다. PR 생성과 push는 사용자가 한다.

### 배포 (사용자 작업, worker는 하지 않음)

1. PR 리뷰와 `main` merge 후 `backend` workflow `publish` job이 끝나기를 기다린다. 태그는 `scripts/image-tag.sh` 규칙의 `<version>-<sha7>`이다.
2. `jammy-exp`의 플랫폼 Secret에 `DASHBOARD_USERS`, `DASHBOARD_HMAC_SECRET`를 추가하고 `HMAC_KEYS`에 `"dashboard"` 항목을 추가한다.
3. overlay 예시:

   ```yaml
   operator-dashboard:
     enabled: true
   dispatcher:
     env:
       ALLOCATION_MODE: ranking
   ```

4. `helm upgrade --install jammy-platform deploy/helm/jammy-platform --namespace jammy-exp -f deploy/helm/jammy-platform/values-<arm>.yaml -f <site-values> -f <overlay> --set-string global.image.tag=<tag> --wait=watcher`. migration 0004는 pre-upgrade hook Job이 적용한다.
5. `kubectl -n jammy-exp port-forward svc/jammy-platform-operator-dashboard 8080:8080` 후 `http://127.0.0.1:8080`에 접속한다.

## 9. 범위 밖

- 지도, 지시 취소/수정, 사용자 관리 UI, 역할별 권한.
- 순번표 이력 snapshot(배분 시점 순번 전체 기록). 제외 사유와 `allocation_mode`만 기록한다.
- 대시보드 metric, Grafana dashboard 변경, Compose 추가.
- instruction-api, portal-publisher, processor 코드 변경.

## 10. 사용자에게 묻는 질문 (권장 기본값 포함)

구현은 권장 기본값으로 진행한다. 다른 답이 오면 해당 작업만 바꾼다.

- Q1. 누적 감축량의 단위. (a) acked command `reduction_kw` 합(kW, 권장 기본값, 즉시 계산 가능), (b) compliance 관측 감축량 합, (c) 적용 시간을 곱한 kWh.
- Q2. 정렬 1순위. (a) 마지막 감축 라운드(지시 `received_at`) 오름차순, 그다음 누적 감축량(권장 기본값, "감축되면 뒤로" 문구를 그대로 구현), (b) 누적 감축량 오름차순을 1순위로(공정성 중심이며, 큰 발전소가 오래 뒤에 남음).
- Q3. 이상 상태 범위. 기본값은 `no_telemetry`, `over_capacity`, 자체 감축으로 설명되지 않는 `drop`, 최근 `timeout`/`error`이고 lookback은 `15m`이다. compliance `not_met`도 이상으로 보아 제외할지 정해야 한다. 권장 기본값은 제외하지 않는 것이다. 제외하면 미이행 발전소가 감축을 피하는 결과가 된다.
- Q4. `jammy-exp`에서 대시보드 노출 방식. (a) ClusterIP와 `kubectl port-forward`(권장 기본값), (b) NodePort(TLS 없음, Basic auth 평문 노출), (c) TLS Ingress와 oauth2-proxy(이 저장소 범위 밖, jammy-5th 작업).
- Q5. 대시보드 DB 계정. (a) v1은 플랫폼 `DATABASE_URL`과 READ ONLY transaction(권장 기본값), (b) SELECT 전용 role과 별도 Secret 키 `DASHBOARD_DATABASE_URL`.
- Q6. 순번표 모드에서 겹치는 유효 구간의 지시가 동시에 있을 때, 이미 감축 중인 발전소의 현재 출력은 이미 줄어든 값이다. 기본값은 별도 처리 없이 현재 출력 기준으로 배분하는 것이다. 다른 규칙(예: 감축 중인 발전소 제외)이 필요한지 정해야 한다.
- Q7. 자산 규모. 수백 개 이하라고 가정하고 인덱스를 추가하지 않는다. 수천 개 이상이면 `commands (asset_id, status)` 인덱스를 추가한다.
- Q8. 대시보드 내부 API를 `contracts/openapi/operator-dashboard.yaml`로 계약화할지. 기본값은 계약화하지 않는 것이다(브라우저 전용 내부 API).
- Q9. 로컬 Compose에 대시보드 서비스를 추가할지. 기본값은 추가하지 않고 README의 `uv run` 절차로 대체하는 것이다.
- Q10. 배포 시점. CI는 `main` push에서만 이미지를 발행한다. merge 전에 `jammy-exp`에서 확인하려면 별도 발행 경로가 필요하다. 기본값은 merge 후 배포다.

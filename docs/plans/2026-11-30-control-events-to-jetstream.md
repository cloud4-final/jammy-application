# 제어 이벤트 JetStream 발행 구현 계획

> 당시 구현 계획을 기록한 문서다. 현재 Go 빌드·검증 절차는 [README](../../README.md)를 따른다.

- 작성일: 2026-11-30
- 기준 commit: `e328209` (`origin/main`, branch `YangJunMan/control-events`)
- 구현 담당: Sonnet worker (이 worktree). 이 문서는 계획만 담는다. commit, push, PR은 하지 않는다.
- 요구사항: "A의 제어 지시·순번표·상태 이벤트를 A JetStream에서 B1 JetStream으로 전달한다." 이번 범위는 **A 앱이 A JetStream stream에 발행**하는 부분까지다. A→B1 전송(mirror/source/leafnode, 네트워크, account)과 B1 consumer는 범위 밖이다.

## 1. 가정

틀리면 구현 전에 coordinator에게 묻는다.

- A1. 지금은 `dispatcher`와 `instruction-api`가 PostgreSQL에만 쓴다. 이벤트의 원본은 이 DB transaction이다. 이벤트는 그 transaction이 commit될 때만 존재해야 한다.
- A2. 각 거점은 자기 DB와 자기 NATS를 쓴다. standby 거점의 DB는 승격 전까지 쓰기 불가이며, 그 거점 dispatcher는 leader lock을 얻지 못한다(`leader_generation` INSERT 실패).
- A3. 이벤트 양은 지시당 수십 건 수준이다. Protobuf 대신 JSON으로 충분하다. B1(Airflow, Python)이 바로 읽을 수 있다.
- A4. `jammy.compliance` 판정은 B1이 계측 Parquet로 직접 재계산하므로 이번 이벤트에 넣지 않는다 (Q3).
- A5. 발행 시점의 순서는 보장하지 않는다. B1은 `event_id`로 중복을 제거하고 `instruction_id`·`asset_id`·시간 구간으로 대사한다.

## 2. 핵심 설계

**Transactional outbox + dispatcher 내 relay.**

1. 상태를 바꾸는 SQL과 같은 statement(data-modifying CTE)에서 `jammy.control_events`에 행을 넣는다. 상태 변경이 commit되면 이벤트도 commit되고, rollback되면 둘 다 없다.
2. dispatcher 안의 별도 asyncio task(relay)가 미발행 행을 읽어 JetStream에 publish하고, PubAck를 받은 행만 `published_at`을 채운다.
3. NATS 장애, 프로세스 종료, PubAck 후 UPDATE 전 종료 모두 행이 미발행으로 남아 다음 루프에서 재발행된다. 유실 없음, 중복 가능.
4. 중복은 `Nats-Msg-Id = event_id`로 JetStream duplicate window(2분) 안에서 제거되고, 그 밖의 중복은 B1이 `event_id`로 제거한다.
5. 제어 경로는 NATS를 기다리지 않는다. 쓰기 경로에 추가되는 것은 같은 statement 안의 INSERT 한 번뿐이다. relay는 leader 연결이 아닌 pool의 다른 연결을 쓰고 `leader.transaction()`의 lock을 잡지 않으므로 dispatch를 막지 않는다.

### 2.1 안전 속성 유지

| 속성 | 처리 |
| --- | --- |
| Leader lock / generation | 이벤트 INSERT는 기존 `leader.transaction()` 또는 `_ranking_transaction` 안의 기존 statement에 붙는다. 새 쓰기 경로 없음. 이벤트에 그 시점 `generation`, `epoch`를 기록한다. |
| Lease epoch, fencing | relay는 `await dispatcher.active_lease()`가 `active`일 때만 batch를 publish한다. non-holder(standby, fenced, lease 만료) 거점은 publish하지 않는다. 미발행 행은 holder가 될 때까지 남는다. |
| command_id 재사용 | `instruction.allocated`는 `_claim`의 `status = 'accepted'` 분기(배분 1회)에서만 만든다. `command.result`는 `_send` 마지막 UPDATE가 실제로 바꾼 행(`RETURNING`)에서만 만든다. failover 재전송으로 0행이 바뀌면 이벤트도 없다. |
| 순번표 transaction | `ranking.updated`는 `refresh_ranking` SQL 안의 CTE로 넣는다. `_ranking_transaction`의 앞뒤 fence 검사를 통과해야 commit된다. `statement_timeout = '1s'` 유지. |
| 비활성 기본값 | `CONTROL_EVENTS_ENABLED=false`면 CTE 조건(`WHERE %(events)s`)이 거짓이라 행이 생기지 않고, relay task와 NATS 연결도 만들지 않는다. migration은 빈 테이블만 추가한다. |

## 3. 이벤트 schema와 subject

### 3.1 Subject와 header

- Subject: `jammy.control.<stream>.<event_type>` (예: `jammy.control.control-jammy-a.command.result`).
- Header: `Nats-Msg-Id: <event_id>`, `Content-Type: application/json`, `Jammy-Event-Type: <event_type>`.
- 기존 subject `jammy.raw.<stream>`, `jammy.quarantine.<stream>`과 겹치지 않는다.

### 3.2 Envelope (JSON, UTF-8)

```json
{
  "schema_version": 1,
  "event_id": "uuid",
  "seq": 123,
  "event_type": "command.result",
  "site_id": "jammy-a",
  "occurred_at": "2026-11-30T01:02:03.456Z",
  "instruction_id": "...",
  "generation": 7,
  "epoch": 3,
  "data": {}
}
```

- `seq`: outbox identity. 사이트 DB 안에서 단조 증가하지만 commit 순서와 다를 수 있다(gap 가능). 정렬 보조용이다.
- `generation`, `epoch`: dispatcher 이벤트만 채운다. `instruction.received`는 `null`이다(`epoch`에는 `lease_epoch`가 있으면 넣는다).
- 시각은 모두 UTC RFC 3339 millisecond(`...Z`). kW는 소수점 3자리 문자열(OpenAPI와 동일).

### 3.3 Event type

| `event_type` | 생성 위치 | `data` |
| --- | --- | --- |
| `instruction.received` | `instruction_api/repo.py` `submit` INSERT, `dispatcher/sqs_drain.py` `_insert` INSERT (새 행일 때만) | `status`(`accepted`/`expired`), `source`, `target_reduction_kw`, `valid_from`, `valid_until`, `routing_keys`, `body_sha256` |
| `instruction.allocated` | `commands.py` `_claim`의 `accepted` 분기, 상태를 `dispatching`으로 바꾸는 UPDATE | `allocation_mode`, `commands`[`command_id`, `asset_id`, `reduction_kw`], `exclusions`[`asset_id`, `reasons`] |
| `command.result` | `commands.py` `_send` 마지막 UPDATE | `command_id`, `asset_id`, `reduction_kw`, `status`(`acked`/`stale_epoch`/`timeout`/`error`), `sent_at`, `acked_at` |
| `instruction.status` | `_finalize`, `expire`, `sqs_drain` 중복 경로의 expire UPDATE | `status`(`dispatched`/`partially_dispatched`/`expired`), `previous_status` |
| `ranking.updated` | `ranking.py` `refresh_ranking` (upsert 또는 delete가 1행 이상일 때만) | `rows`[`asset_id`, `rank_order`, `cumulative_reduction_kw`, `last_curtailed_round_at`, `last_acked_at`, `abnormal`] 전체 표 |

`ranking.updated`는 순번표가 실제로 바뀐 refresh에서만 생긴다. 매초 refresh 해도 변화가 없으면 이벤트가 없다.

계약 문서는 `contracts/CONTROL_EVENTS.md`, fixture는 `contracts/testdata/control_event_cases.json`(type별 예시 1건)이다.

## 4. DB migration

`contracts/db/migrations/0005_control_events.up.sql`:

```sql
CREATE TABLE jammy.control_events (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE,
    event_type text NOT NULL CHECK (event_type IN (
        'instruction.received', 'instruction.allocated', 'command.result',
        'instruction.status', 'ranking.updated'
    )),
    site_id text NOT NULL,
    instruction_id text,
    generation bigint,
    epoch bigint,
    data jsonb NOT NULL,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz
);
CREATE INDEX control_events_unpublished ON jammy.control_events (seq)
    WHERE published_at IS NULL;

CREATE FUNCTION jammy.rfc3339_ms(ts timestamptz) RETURNS text
LANGUAGE sql IMMUTABLE STRICT
RETURN to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"');
```

`0005_control_events.down.sql`: `DROP FUNCTION jammy.rfc3339_ms(timestamptz); DROP TABLE jammy.control_events;`

- `instruction_id`에 FK를 걸지 않는다. ranking 이벤트는 값이 없다.
- 보존: relay가 `published_at < now() - interval '7 days'`인 행을 10분마다 삭제한다 (Q2). 미발행 행은 지우지 않는다.

## 5. Relay 동작

`apps/dispatcher/src/dispatcher/control_events.py`의 `ControlEventRelay`, `main.serve`의 TaskGroup에서 활성화 시에만 시작한다.

1. 시작 시 `jammy_common.nats.connect_until_stop`로 연결한다. 연결 전에도 dispatch는 계속된다.
2. 연결 후 stream을 생성하거나 갱신한다(ingest `JetStreamSink.prepare`와 같은 `stream_info` → `add_stream`/`update_stream` 패턴). 실패하면 1초 후 재시도한다.
3. 루프(1초 주기, 처리할 행이 꽉 찼으면 즉시 반복):
   - `active_lease().active`가 아니면 건너뛴다.
   - pool 연결(`pool.connection(timeout=1)`)로 `SELECT ... WHERE published_at IS NULL ORDER BY seq LIMIT 100`.
   - 각 행을 envelope로 만들어 `js.publish(subject, body, headers=..., stream=..., timeout=2)`. 첫 실패에서 batch를 멈춘다.
   - PubAck 받은 `seq` 목록을 `UPDATE ... SET published_at = now() WHERE seq = ANY(%s)`.
   - 오류(NATS, psycopg)는 warning 로그 + counter `error`, 1초 backoff. 예외를 TaskGroup으로 올리지 않는다.
4. 종료 시 NATS client를 닫는다.

Metric (`contracts/METRICS.md`에 추가):

- `jammy_dispatcher_control_events_total{result="published|error"}`
- `jammy_dispatcher_control_events_backlog` (마지막 루프의 미발행 행 수, `count(*)` on partial index)

readiness에 NATS를 넣지 않는다. NATS가 없어도 dispatcher는 Ready여야 한다.

## 6. Stream 설정과 보존

| 항목 | 값 | 이유 |
| --- | --- | --- |
| Name | `CONTROL_EVENTS_STREAM` (Helm 기본 `control-<global.siteId>`) | ingest의 `INGEST_STREAM`과 같은 문자 검증(`>*. /\` 공백 금지) |
| Subjects | `jammy.control.<stream>.>` | raw/quarantine과 분리 |
| Storage / Replicas | File / 1 | ingest와 동일 |
| Retention | Limits | B1 mirror/source가 읽는다. 소비해도 지우지 않는다 |
| MaxAge | `CONTROL_EVENTS_MAX_AGE`, 기본 `168h` | A→B1 링크 장애를 버틴다 |
| MaxBytes | `CONTROL_EVENTS_MAX_BYTES`, 기본 `1GiB` | raw stream(`JS_MAX_BYTES` 60GiB)과 별도 상한 |
| Discard | New | 상한 초과 시 publish 거절 → 행이 outbox에 남아 유실 없음 |
| Duplicate window | 2분 | ingest와 동일 |
| Compression | None | ingest와 동일 |

raw stream 영향 없음:

- archiver와 processor의 `NATS_STREAMS`는 Helm이 `ingest.instances[].stream`에서만 만든다. 새 stream은 들어가지 않는다.
- consumer는 `filter_subject=jammy.raw.<stream>`을 쓴다. 새 subject와 겹치지 않는다.
- JetStream 서버 저장 공간은 raw 합계 + 1GiB 이상이어야 한다. HANDOVER에 적는다.

## 7. 설정과 Helm

`contracts/ENV.md`에 `## control events` 절을 추가한다.

| Variable | Default | Required | 서비스 |
| --- | --- | --- | --- |
| `CONTROL_EVENTS_ENABLED` | `false` | No | instruction-api, dispatcher |
| `CONTROL_EVENTS_STREAM` | — | dispatcher에서 활성화 시 | dispatcher |
| `CONTROL_EVENTS_MAX_AGE` | `168h` | No | dispatcher |
| `CONTROL_EVENTS_MAX_BYTES` | `1GiB` | No | dispatcher |

- dispatcher는 활성화 시 `NATS_URL`(+선택 `NATS_CREDS_FILE`)이 필요하다. `PIPELINE_MODE`와 무관하다.
- dispatcher는 활성화 시 `DB_POOL_MAX >= 2`를 요구한다(leader 연결 1 + relay 1). 아니면 `ConfigError`.
- instruction-api는 NATS를 쓰지 않는다. outbox에 쓰기만 한다.

Helm (`deploy/helm/jammy-platform`):

- `values.yaml`: `global.controlEvents: {enabled: false, stream: "", maxAge: "", maxBytes: ""}`. `values.schema.json`에 같은 키 추가.
- `_helpers.tpl` `jammy.workload`:
  - enabled면 instruction-api와 dispatcher에 `CONTROL_EVENTS_ENABLED=true`.
  - dispatcher에는 `CONTROL_EVENTS_STREAM`(기본 `printf "control-%s" $global.siteId`), `NATS_URL`(`required "global.nats.url is required when global.controlEvents.enabled"`), 값이 있을 때만 `MAX_AGE`/`MAX_BYTES`.
  - `$natsCreds`를 `and (or $jetstream $dispatcherEvents) $global.nats.existingSecret`로 넓혀 dispatcher에도 creds volume을 마운트.
- disabled면 렌더링 결과가 지금과 동일해야 한다.
- `docs/backend/HANDOVER.md`: dispatcher의 NATS 권한(`jammy.control.>` publish, stream 생성·조회), 저장 공간, 활성화 절차 3~4줄.

compose(`deploy/compose`)는 이번에 바꾸지 않는다 (Q4).

## 8. 작업 순서

공통 명령:

```sh
PYTEST() { uv run --frozen --python 3.14.10 --package "$1" --with pytest==9.1.1 --with testcontainers==4.14.2 --with httpx==0.28.1 pytest "${@:2}"; }
LINT() { uvx --python 3.14.10 ruff@0.16.10 check --target-version py314 "$@"; }
```

각 단계는 테스트를 먼저 쓰고 실패를 확인한 뒤 구현한다.

### T1. Migration

- 테스트 먼저: `apps/dispatcher/tests/test_control_events.py`에 PG fixture(기존 `test_dispatch.py`의 `postgres` fixture 패턴)로 `jammy.control_events` INSERT 후 `event_id` 기본값, `event_type` CHECK 위반, `jammy.rfc3339_ms('2026-11-30 01:02:03.4567+09')` = `'2026-11-29T16:02:03.456Z'` 검증.
- 구현: `0005_control_events.{up,down}.sql`.
- 검증: `PYTEST dispatcher apps/dispatcher/tests/test_control_events.py -q` · `make migrations-check`

### T2. instruction-api `instruction.received`

- 테스트 먼저 (`apps/instruction-api/tests/test_api.py`): (a) 활성화 시 새 지시 1건당 이벤트 1행, `data` 필드와 `lease_epoch`가 맞음 (b) 같은 body 재전송(200 existing)과 409 conflict는 이벤트 없음 (c) 비활성 시 0행.
- 구현: `repo.submit`의 INSERT를 `WITH inserted AS (INSERT ... RETURNING ...), ev AS (INSERT INTO jammy.control_events ... SELECT ... FROM inserted WHERE %(events)s) SELECT ... FROM inserted`로 바꾼다. `create_app`/`main`에서 `parse_bool("CONTROL_EVENTS_ENABLED", env("CONTROL_EVENTS_ENABLED", "false"))`를 읽어 전달.
- 검증: `PYTEST instruction-api apps/instruction-api -q` · `LINT apps/instruction-api`

### T3. dispatcher 쓰기 경로

- 테스트 먼저 (`test_control_events.py`, 기존 `test_dispatch.py`/`test_ranking.py`/`test_sqs.py` fixture 재사용):
  1. SQS 새 지시 → `instruction.received` 1건, 중복 메시지 → 0건, 만료 중복 → `instruction.status(expired)` 1건.
  2. `dispatch_one` 1회(plantsim mock 200) → `instruction.allocated` 1건(commands·exclusions 포함), `command.result(acked)` command 수만큼, `instruction.status(dispatched)` 1건. `generation`/`epoch`가 command 행과 같음.
  3. failover 재개: `dispatching` 지시를 새 generation으로 재개 → `instruction.allocated` 추가 없음, 같은 `command_id`로 `command.result` 1건.
  4. stale generation에서 `_send` 마지막 UPDATE가 0행 → 이벤트 없음.
  5. ranking 모드: 첫 refresh → `ranking.updated` 1건, 변화 없는 두 번째 refresh → 0건. `_RankingFenceLost`로 rollback되면 0건.
  6. `expire()` → 만료된 지시마다 `instruction.status(expired)`.
  7. 비활성(`control_events=False`) 시 위 시나리오 모두 0행이고 기존 테스트 결과가 동일.
- 구현: `Dispatcher(..., control_events=False)`, `SQSDrain(..., control_events=False)`, `refresh_ranking(..., events=False, site_id="")` 인자 추가. 각 UPDATE/INSERT를 `RETURNING` + CTE INSERT로 바꾼다. `_claim`에서는 commands INSERT와 exclusions 이후, `dispatching` UPDATE에 CTE를 붙여 `jsonb_agg`로 commands·exclusions를 담는다.
- 검증: `PYTEST dispatcher apps/dispatcher -q` · `LINT apps/dispatcher`

### T4. Relay와 설정

- 테스트 먼저 (`test_control_events.py`, NATS container `nats:2.15.3` `-js`, archiver 테스트 fixture 패턴):
  1. 미발행 3행 → relay 1회 → stream에 3개 메시지, subject·header·envelope 일치, 3행 `published_at` 채워짐.
  2. NATS 중지 상태 → relay 1회 → 오류 counter, 행 그대로. NATS 재시작 후 발행됨.
  3. publish 성공 후 UPDATE 전 실패(UPDATE를 예외로 patch) → 다음 루프 재발행, stream 메시지 수는 duplicate window로 그대로.
  4. `active_lease()` 비활성 → publish 0건.
  5. 7일 지난 발행 행 삭제, 미발행 행은 유지.
  6. 설정: 활성화 + `CONTROL_EVENTS_STREAM` 누락/잘못된 문자/`DB_POOL_MAX=1` → `ConfigError`. 비활성 시 `NATS_URL` 없이 기동(`test_cli.py` 패턴).
  7. NATS가 응답하지 않아도 `dispatch_one`이 정상 완료(relay task가 publish 중 block된 상태에서 dispatch 1회 성공).
- 구현: `control_events.py`(`ControlEventRelay`, stream prepare), `main.serve`에서 설정 읽기와 task 시작, metric 2개.
- 검증: `PYTEST dispatcher apps/dispatcher -q` · `LINT apps/dispatcher`

### T5. 계약과 문서

- 테스트 먼저: `libs/py/tests/test_config.py` 또는 `test_control_events.py`에서 `contracts/testdata/control_event_cases.json`의 각 예시가 relay의 envelope 생성 결과와 key 집합이 같은지 검증.
- 구현: `contracts/CONTROL_EVENTS.md`(§3 내용 + B1 요구사항 §9), fixture, `contracts/ENV.md`, `contracts/METRICS.md`, `docs/backend/HANDOVER.md`, `apps/dispatcher/README.md`, `apps/instruction-api/README.md`.
- 검증: `PYTEST dispatcher apps/dispatcher/tests/test_control_events.py -q`

### T6. Helm

- 테스트 먼저: `deploy/helm/jammy-platform/tests/control_events_test.yaml` (helm-unittest)
  1. 기본값: dispatcher·instruction-api env에 `CONTROL_EVENTS_*` 없음, mvp에서 dispatcher에 `NATS_URL` 없음.
  2. `global.controlEvents.enabled: true`, mvp + `global.nats.url`: dispatcher에 `NATS_URL`, `CONTROL_EVENTS_STREAM=control-jammy-a`, instruction-api에 `CONTROL_EVENTS_ENABLED=true`. processor/archiver `NATS_STREAMS` 불변.
  3. enabled + `global.nats.url` 없음 → 렌더링 실패 메시지.
  4. enabled + `global.nats.existingSecret` → dispatcher에 creds volume.
- 구현: `values.yaml`, `values.schema.json`, `_helpers.tpl`, chart `README.md`.
- 검증: `make helm-test`

### T7. 전체

- `make py-test` · `make helm-test` · `make migrations-check` · `go build ./...`

## 9. B1 쪽에 필요한 것 (범위 밖, 참고)

- A의 `control-<siteId>` stream을 B1 JetStream에 `sources`(또는 mirror)로 복제한다. 필터 `jammy.control.>`. A의 MaxAge(168h)보다 짧은 링크 장애만 버틴다.
- B1 consumer는 durable pull consumer로 읽고 `event_id`로 중복 제거한 뒤 저장한다.
- 대사 키: `instruction_id`, `asset_id`, 적용 구간 `[greatest(valid_from, sent_at), valid_until)` (dispatcher `ranking.py`의 drop 판정과 같은 구간). 계측 Parquet의 `routing_key` = `asset_id`.
- failover 후 B 거점이 발행하는 이벤트는 같은 subject 규칙에 `site_id`만 다르다. 같은 `command_id`가 두 사이트에서 올 수 있으므로 `(command_id, status)`로 최종 결과를 고른다.

## 10. 미결 질문 (권장 기본값)

- Q1. Stream 이름과 위치: dispatcher가 stream을 직접 생성·갱신해도 되는가, 아니면 인프라(jammy-5th)가 미리 만들고 앱은 조회만 하는가? **권장: ingest와 같이 앱이 생성·갱신.**
- Q2. outbox 보존 기간: 발행된 행을 DB에 얼마나 남기는가? **권장: 7일 고정 상수, 설정 없음.**
- Q3. compliance 판정(`jammy.compliance`)도 이벤트로 보낼까? **권장: 보내지 않음.** B1이 계측으로 재계산한다.
- Q4. 로컬 compose split 프로필에서 기본 활성화할까? **권장: 이번에는 안 함.** testcontainers 테스트로 검증한다.
- Q5. Stream 기본값 `MaxAge 168h`, `MaxBytes 1GiB`가 A→B1 링크 장애 허용 시간에 맞는가? **권장: 그대로 두고 운영 값은 사이트 values로 덮어쓴다.**

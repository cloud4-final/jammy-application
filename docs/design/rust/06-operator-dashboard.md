# operator-dashboard Rust 설계

## 유지하는 계약

- Go가 만든 `testdata/api_golden`과 `error_bodies_golden.json`을 byte 단위로 맞춘다. 숫자는 소수 셋째 자리에서 half-even으로 반올림한 문자열이다.
- 화면과 API는 모두 Basic auth 뒤에 둔다. 설정에 없는 사용자 이름과 password는 log에 남기지 않는다.
- 명령 제출은 `Origin`과 `Host`가 같을 때만 받는다. 받은 body를 바꾸지 않고 server에서 HMAC으로 서명해 instruction-api로 보낸다. Redirect는 따라가지 않는다.
- 조회 하나는 `REPEATABLE READ READ ONLY` transaction 하나로 읽는다. 응답 안의 값은 모두 같은 시점이다.

## 직렬 구간 제거

Go는 snapshot 하나에서 query를 하나씩 보내고 응답을 기다린다. 화면 하나에 query가 3~6개이므로 DB 왕복도 그만큼 쌓인다.

Rust는 같은 connection에 query를 연달아 보낸다(pipelining). Transaction과 connection은 그대로 하나이므로 snapshot 일관성이 유지되고 `DB_POOL_MAX=2`도 늘리지 않는다.

| 화면 | Go query 왕복 | Rust query 왕복 |
|---|---|---|
| 개요 | 4 | 1 |
| 명령 상세 | 3 | 1 |
| 발전소 상세 | 4 | 1 |
| 명령을 고른 발전소 상세 | 6 | 2 |

왕복 횟수는 statement가 cache된 뒤의 값이며 `BEGIN`과 `COMMIT`은 뺐다. 명령을 고른 발전소 상세는 측정 구간이 명령의 시각에 달려 있어 두 번으로 나눈다.

## 명령 제출 확인

서명하기 전에 server 시계로 다음을 확인한다. 어긋나면 422로 거절하고 upstream에 보내지 않는다.

- `valid_until`이 지금보다 뒤이고 900초 안이다. DB 조회 뒤에 한 번 더 확인한다.
- 화면이 보낸 `basis_as_of`가 `STATE_MAX_AGE_SECONDS`(최대 900초)보다 오래되지 않았고 300초 넘게 앞서지 않는다.
- 같은 대상의 DB 계량 시각도 같은 조건을 만족하고, 화면의 시각보다 오래되지 않다. 대상 중 하나라도 최신 계량이 없으면 거절한다.

## 조회 cache

개요, 명령 목록, 순위, 이상 목록은 query string이 없을 때만 결과를 1초 동안 함께 쓴다. 같은 화면을 동시에 열어도 DB query는 한 번이다. 먼저 요청한 사용자가 끊어도 query는 끝까지 돌고 뒤의 사용자가 결과를 받는다. 실패는 저장하지 않는다. 명령 제출 확인은 cache를 쓰지 않는다.

`/api/trend`는 발전소별 1분 평균 출력을 더한 값을 60분만큼 돌려준다. 늦게 도착한 계량이 아직 더해질 수 있는 바로 앞 1분과 진행 중인 1분은 뺀다. 읽는 row가 많아 결과를 30초 동안 함께 쓰고, query string이 있어도 cache를 쓴다.

## DB connection

- 접속할 host는 `target_session_attrs`로 고르고, 연결한 뒤에 session을 read-only로 바꾼다. 순서를 바꾸면 primary도 read-only로 보여 접속하지 못한다.
- Pool에서 꺼낼 때 connection을 확인한다. 죽은 옛 primary의 connection은 버리고 새 primary에 붙는다.
- Session에 `statement_timeout=5s`를 둔다. Rust는 future를 버려도 server의 query가 멈추지 않으므로 DB가 직접 끊게 한다.

## Go와 다른 점

- 운영 화면(`static/`)과 `/api/trend`는 Rust에만 있다. Go 화면은 이전 모습 그대로 두므로 static file은 Go와 비교하지 않는다.
- Admin port는 다른 Rust 서비스와 같은 공통 구현을 쓴다. `/livez`, `/readyz`, `/metrics`의 status는 같고, 없는 경로의 problem JSON과 끝 slash redirect는 없다.
- Static file은 `ETag`와 `If-None-Match`만 지원한다. `Range`와 `Last-Modified`는 없다.
- 잘못된 percent escape가 있는 URL은 400 problem JSON으로 거절한다.

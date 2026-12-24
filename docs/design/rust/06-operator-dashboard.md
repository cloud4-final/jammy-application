# operator-dashboard Rust 설계

## 유지하는 계약

- Go가 만든 `testdata/api_golden`과 `error_bodies_golden.json`을 byte 단위로 맞춘다. 숫자는 소수 셋째 자리에서 half-even으로 반올림한 문자열이다.
- 화면과 API는 모두 로그인 뒤에 둔다. 로그인 cookie나 Basic auth를 받는다. 로그인 화면이 쓰는 CSS, 글꼴, `theme.js`, `login.js`, `favicon.svg`만 로그인 없이 준다. 로그인 규칙은 `07-portal-web.md`의 "로그인"과 같다. 설정에 없는 사용자 이름과 password는 log에 남기지 않는다.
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

`/api/sites`는 `DASHBOARD_ASSET_SITES_FILE`의 발전소 위치를 돌려준다. `jammy.assets`에 위치 column이 없어서 file로 받으며, 형식은 `PORTAL_ASSET_SITES_FILE`과 같다. File이 없으면 화면에 지도가 나오지 않는다. 지도 윤곽(`static/korea.svg`)은 public domain인 Natural Earth 1:10m 시도 경계를 줄여 만들었다.

`/api/session`은 로그인한 사용자 이름, cookie 로그인 여부, `BUSINESS_PORTAL_URL`을 `{"business_portal": ..., "session": ..., "user": ...}`로 돌려준다. `session`이 참일 때만 로그아웃 단추를 보인다. 이름은 화면 상단에, 주소는 포털 전환 메뉴와 홈 링크에 쓴다. 주소가 비어 있으면 둘 다 숨긴다.

글꼴은 IBM Plex Sans KR 1.1.0(npm `@ibm/plex-sans-kr`)의 400·600·700 원본 woff2를 고치지 않고 binary에 담아 제공한다. SIL OFL 1.1 전문은 `static/IBMPlexSansKR-LICENSE.txt`에 있다.

`/api/system`은 운영 상태를 항목별로 따로 조회한다. 항목마다 1.5초 제한을 두고, 실패한 항목은 `null`로 돌려준다. 모든 항목이 실패할 때만 503을 돌려준다. 화면은 `null`과 빈 기록을 "정보 없음"으로 보인다. 결과는 다른 목록처럼 1초 동안 함께 쓴다. 읽는 table은 `latest_state`, `summary_1m`, `leader_generation`, `commands`, `site_lease_state`, `archive_exports`, `quarantine`이다. `consumer_cursor`는 `PIPELINE_MODE=direct-db`일 때만 쓰이므로 넣지 않는다.

`/api/audit`은 지시 접수, 명령 전송, 이행 판정, `control_events`의 배분과 상태 변경을 시간순으로 50줄씩 돌려준다. 같은 지시, 같은 종류, 같은 초의 명령과 판정은 한 줄로 묶고 결과별 발전소 수와 감축량 합을 준다. 줄마다 발전소는 ID 순서로 50곳까지 함께 준다. Query string은 `minutes`(기본 1440, 최대 10080), `kind`, `instruction_id`, `page`(최대 100)이다. 기간 안의 최근 지시 200건까지만 읽고, 넘으면 `instructions_capped`로 알린다. `control_events`는 최근 20,000건 안에서 찾으며, 조회에 실패하면 나머지만 돌려준다. 입력한 사용자는 DB에 없어 돌려주지 않는다.

## DB connection

- 접속할 host는 `target_session_attrs`로 고르고, 연결한 뒤에 session을 read-only로 바꾼다. 순서를 바꾸면 primary도 read-only로 보여 접속하지 못한다.
- Pool에서 꺼낼 때 connection을 확인한다. 죽은 옛 primary의 connection은 버리고 새 primary에 붙는다.
- Session에 `statement_timeout=5s`를 둔다. Rust는 future를 버려도 server의 query가 멈추지 않으므로 DB가 직접 끊게 한다.

## Go와 다른 점

- 운영 화면(`static/`)과 `/api/trend`는 Rust에만 있다. Go 화면은 이전 모습 그대로 두므로 static file은 Go와 비교하지 않는다.
- Admin port는 다른 Rust 서비스와 같은 공통 구현을 쓴다. `/livez`, `/readyz`, `/metrics`의 status는 같고, 없는 경로의 problem JSON과 끝 slash redirect는 없다.
- Static file은 `ETag`와 `If-None-Match`만 지원한다. `Range`와 `Last-Modified`는 없다.
- 잘못된 percent escape가 있는 URL은 400 problem JSON으로 거절한다.

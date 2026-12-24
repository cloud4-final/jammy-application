# portal-web Rust 설계

## 유지하는 계약

- 사용자는 로그인한 tenant의 객체만 읽는다. 객체 안의 `tenant_id`가 다르면 502로 거절한다.
- HTML은 Go template의 출력과 같다. 같은 입력으로 Go가 만든 HTML을 `tests/golden`에 두고 비교한다.
- 객체를 읽지 못해도 홈 화면과 정산 리포트는 열린다. 계량 영역에만 안내 문구를 보인다.
- `/public/status`는 허용한 네 필드만 내보낸다. 3분이 지난 snapshot은 `checking`으로 바꾼다.
- 계량 읽기 2초, 추이 전체 4초, 리포트 읽기 5초, 객체 크기 1 MiB 제한을 둔다.

## 병렬 읽기

추이 화면 하나는 분 단위 객체를 최대 60개 읽는다. 한 번에 6개씩 읽고 순서를 유지한다. Go는 객체마다 goroutine을 만들고 semaphore에서 기다리게 한다. Rust는 `buffered(6)` stream 하나로 처리하므로 요청마다 task를 만들지 않는다.

읽은 분은 61분 동안 memory에 둔다. 계정마다 61개, 최소 2,048개까지다.

## 실시간 화면

`PORTAL_LIVE_KEY`를 주면 task 하나가 1초마다 조건부 GET으로 객체를 읽어 tenant별로 나눈다. S3 읽기 수는 접속자 수와 무관하다.

- `GET /events`(SSE)는 바뀐 값만 보낸다. 값이 그대로여도 5초마다 한 번 보낸다. 연결은 최대 3,000개, 약 15분이다. 넘으면 503과 `Retry-After: 30`으로 답한다.
- 첫 집계는 HTML 전체를, 그다음은 숫자만 보낸다. 발전소 목록이 바뀌면 다시 전체를 보낸다.
- `GET /now`는 SSE가 끊겼을 때 쓰는 JSON이다. `ETag`로 같은 값의 재전송을 막는다.
- `epoch`과 `as_of`가 뒤로 가는 객체는 버린다.

접속마다 task를 만들지 않는다. 상태는 `watch` channel 하나에 두고, 각 응답 stream이 바뀐 사실만 통지받는다. JSON은 tenant마다 한 번 만들어 `Arc`로 나눠 쓴다. 느린 사용자는 중간 값을 건너뛰고 최신 값을 받으므로 사용자별 대기열이 없다.

## 화면 모양

`templates/portal-shared.css.html`은 운영자 콘솔의 `static/shared.css`와 내용이 같다. 왼쪽 메뉴, 상단 줄, 카드, 열 너비는 이 파일에서만 정한다. 한쪽을 고치면 다른 쪽에도 그대로 복사한다. 처음에는 밝은 화면이며, 사용자가 고른 어두운 화면만 browser에 기억한다.

## 로그인

두 포털은 `jammy_common::login` 하나를 함께 쓴다. 흐름은 홈, 포털 선택, 로그인, 포털, 로그아웃, 홈이다.

- `/login`은 로그인 화면이고 `POST /login`이 cookie를 준다. `POST /logout`은 cookie를 지우고 홈으로 보낸다.
- 로그인하지 않은 browser가 화면을 열면 `/login?next=<원래 주소>`로 보낸다. `/`에서는 홈을 보인다. `next`는 같은 사이트의 경로만 쓰고, 나머지는 `/`로 바꾼다.
- cookie는 계정 이름, 만료 시각, HMAC-SHA256 서명으로 된다. 8시간 뒤 만료한다. 비밀번호는 넣지 않는다. 서명에 비밀번호 hash를 섞으므로 비밀번호를 바꾸거나 계정을 지우면 그 계정의 cookie도 무효가 된다.
- cookie 이름은 `jammy_portal_session`과 `jammy_operator_session`이다. 서명에 cookie 이름을 섞으므로 두 포털의 cookie를 서로 바꿔 쓸 수 없다.
- `HttpOnly`, `SameSite=Lax`를 붙인다. `X-Forwarded-Proto`가 `https`이면 `Secure`도 붙인다. 이 header가 없으면 http로 본다.
- `POST /login`과 `POST /logout`은 `Origin`이 `X-Forwarded-Proto`와 `Host`로 만든 주소와 같아야 한다. 앞단 proxy는 browser가 쓴 `Host`를 넘겨야 한다. 감축 지시 입력은 전부터 `Origin`을 검사한다.
- 같은 계정은 5번째, 같은 접속 주소는 20번째 실패부터 다음 시도를 1초, 2초, 4초로 늘려 최대 30초 늦춘다. 그 사이에는 429를 준다. 접속 주소는 `X-Forwarded-For`의 마지막 값이고, 없으면 연결 주소다. 15분 동안 실패가 없으면 잊는다.
- Basic auth는 그대로 받는다. `ssh-login`, `curl`이 쓴다. Basic auth로 들어온 화면에는 로그아웃 단추가 없다.
- browser가 보낸 요청의 401에는 `WWW-Authenticate`를 넣지 않는다. 화면의 `fetch`와 SSE가 받는 401에도 이 header가 있으면 browser가 자체 로그인 창을 연다. `Accept`에 `text/html`이 있거나 `User-Agent`에 `Mozilla/`가 있으면 browser로 본다.

알려진 한계:

- 서버는 로그인 목록을 두지 않는다. 로그아웃은 그 browser의 cookie만 지운다. 복사된 cookie는 만료되거나 비밀번호가 바뀔 때까지 쓸 수 있다.
- 실패 횟수는 process마다 따로 센다. Basic auth 실패는 세지 않는다.
- 이미 열린 SSE 연결은 로그인이 만료되어도 연결 수명인 약 15분까지 이어진다.

## 화면 이동과 오류 화면

- `/service`는 로그인한 사용자의 공지와 서비스 상태 화면이다. 공개 주소 `/notices`와 `/service-status`는 로그인 없이 그대로 열린다. 공지 자료를 받는 곳이 없어 "등록된 공지가 없습니다"만 보인다.
- `/welcome`은 두 포털의 홈이다. `OPERATOR_CONSOLE_URL`이 있을 때만 운영자 콘솔 입구와 포털 전환 메뉴를 보인다. `/welcome`은 공개 화면이라 이 주소도 공개된다. 인터넷에 여는 포털에서는 비워 둔다.
- 4xx와 5xx 글자 응답은 `Accept`에 `text/html`이 있을 때만 포털 모양 화면으로 바꾼다. status는 그대로다. 로그인하지 않은 요청에는 메뉴와 사업자 이름을 보이지 않는다.
- 글꼴은 `/fonts/`에서 로그인 없이 제공하고 하루 동안 cache한다. 외부 주소를 부르지 않는다.

## 비밀값 입력

`PORTAL_USERS_FILE`과 `PORTAL_ASSET_SITES_FILE`은 file 경로 대신 `secretsmanager://<이름>`을 받는다.

## CA 설정

Live는 `AWS_CA_BUNDLE`이 아니라 `SSL_CERT_FILE`로 Garage 인증서를 준다. 이 인증서는 CA가 아닌 서버 인증서라서 `rustls`의 기본 검증이 거절한다. S3 client는 `AWS_CA_BUNDLE`이 없으면 `SSL_CERT_FILE`도 같은 규칙으로 읽는다. Bundle에 있는 인증서와 정확히 같으면 받아들인다.

## Go와 다른 점

- 추이 JSON에서 소수부가 없는 실수를 `6`이 아니라 `6.0`으로 쓴다. 값은 같다.
- `PORTAL_USERS_FILE`, `S3_BUCKET`, `S3_ENDPOINT`가 없으면 `<이름> is required` 한 줄을 남기고 끝난다. Go는 JSON log로 남긴다.
- `PUBLIC_STATUS_URL`이 redirect를 돌려주면 따라가지 않고 실패로 본다.

## 저장소 장애

`PORTAL_COPY_URL`을 주면 Garage에서 읽지 못한 tenant view를 `portal-publisher`가 AWS에 올린 사본에서 읽는다.

- Garage가 실패하거나 1초 안에 답하지 않으면 사본을 읽고, 30초 동안은 Garage를 거치지 않는다.
- Garage에 객체가 없을 때도 사본을 찾는다. 장애 동안의 1분 view는 AWS에만 있을 수 있기 때문이다.
- 사본 읽기는 2초씩 최대 3번 시도한다. 죽은 node의 replica로 연결될 수 있기 때문이다.
- 정산 리포트는 사본이 없다. Garage가 멈추면 볼 수 없다.

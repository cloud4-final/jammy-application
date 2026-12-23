# portal-web Rust 설계

## 유지하는 계약

- 사용자는 로그인한 tenant의 객체만 읽는다. 객체 안의 `tenant_id`가 다르면 502로 거절한다.
- HTML은 Go template의 출력과 같다. 같은 입력으로 Go가 만든 HTML을 `tests/golden`에 두고 비교한다.
- 객체를 읽지 못해도 홈 화면과 정산 리포트는 열린다. 계량 영역에만 안내 문구를 보인다.
- `/public/status`는 허용한 네 필드만 내보낸다. 3분이 지난 snapshot은 `checking`으로 바꾼다.
- 계량 읽기 2초, 추이 전체 4초, 리포트 읽기 5초, 객체 크기 1 MiB 제한을 둔다.

## 병렬 읽기

추이 화면 하나는 분 단위 객체를 최대 60개 읽는다. 한 번에 6개씩 읽고 순서를 유지한다. Go는 객체마다 goroutine을 만들고 semaphore에서 기다리게 한다. Rust는 `buffered(6)` stream 하나로 처리하므로 요청마다 task를 만들지 않는다.

읽은 분은 75초 동안 memory에 둔다. 최대 2,048개다.

## CA 설정

Live는 `AWS_CA_BUNDLE`이 아니라 `SSL_CERT_FILE`로 Garage 인증서를 준다. 이 인증서는 CA가 아닌 서버 인증서라서 `rustls`의 기본 검증이 거절한다. S3 client는 `AWS_CA_BUNDLE`이 없으면 `SSL_CERT_FILE`도 같은 규칙으로 읽는다. Bundle에 있는 인증서와 정확히 같으면 받아들인다.

## Go와 다른 점

- 추이 JSON에서 소수부가 없는 실수를 `6`이 아니라 `6.0`으로 쓴다. 값은 같다.
- `PORTAL_USERS_FILE`, `S3_BUCKET`, `S3_ENDPOINT`가 없으면 `<이름> is required` 한 줄을 남기고 끝난다. Go는 JSON log로 남긴다.
- `PUBLIC_STATUS_URL`이 redirect를 돌려주면 따라가지 않고 실패로 본다.

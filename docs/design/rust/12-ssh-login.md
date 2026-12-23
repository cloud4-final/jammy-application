# ssh-login Rust 설계

SSH tunnel 뒤에서 dashboard와 portal에 로그인 화면을 붙이는 로컬 도구다. image가 없고 배포하지 않는다. 대상 코드는 `apps/ssh-login`, 새 코드는 `rust/crates/ssh-login`이다. 인증 방식의 근거는 ADR 0004다.

## 유지하는 계약

- flag, `SSH_LOGIN_*_ADDR`, 기본 주소, IPv4 listen, exit code
- `localhost`와 `127.0.0.1` Host만 허용한다. 읽기가 아닌 요청은 Origin이 같아야 한다
- 로그인 전 요청은 upstream에 닿지 않는다. upstream이 200일 때만 session을 만든다
- session 30분, 최대 256개, HttpOnly와 SameSite=Strict cookie
- cookie는 upstream으로, `Set-Cookie`와 `WWW-Authenticate`는 browser로 전달하지 않는다

## 병렬 처리

없다. 사용자 한 명이 쓰는 도구다.

## Go와 다른 점

- 요청 body를 1 MiB까지 모아 보낸다. 더 크면 413이다. 응답은 stream으로 보낸다.
- HTTP upgrade는 전달하지 않는다. 두 upstream 모두 쓰지 않는다.
- 비밀번호 대신 만들어 둔 `Authorization` 값만 메모리에 둔다.
- 시작할 때 listen 주소를 출력한다.

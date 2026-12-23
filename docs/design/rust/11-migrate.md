# migrate Rust 설계

`golang-migrate` v4.20.1을 감싼 image를 작은 Rust migrator로 바꾼다. 대상 코드는 `apps/migrate`, 새 코드는 `rust/crates/migrate`다. `contracts/db/migrations`의 SQL은 바꾸지 않는다.

## 유지하는 계약

- `/migrate-from-env -path /migrations up`, `/migrate`, `/migrations`, `-version`
- `DATABASE_URL`, `DATABASE_URL_FILE`, multi-host DSN, `PGOPTIONS`, `PGCONNECT_TIMEOUT`
- `public.schema_migrations(version, dirty)`와 갱신 순서: dirty 표시, SQL 실행, dirty 해제
- advisory lock id. Go와 Rust migrator가 동시에 떠도 서로 기다린다
- file 하나를 simple query 하나로 보낸다. 여러 문장이 한 transaction이 되는 성질이 같다

golang-migrate와 번갈아 올리고 내리는 시험으로 확인한다. 그래서 되돌리기는 image tag만 바꾸면 된다. `make migrations-check`는 계속 upstream image를 쓴다. SQL의 판정자를 독립으로 두기 위해서다.

## 병렬 처리

없다. migration은 순서와 lock이 본질이다.

## Go와 다른 점

- 지원하는 명령은 `up [N]`, `down N`, `down -all`, `goto V`, `force V`, `version`이다. `drop`과 `create`는 없다. `down`은 확인 질문 대신 `-all`을 요구한다.
- `-prefetch`, `-lock-timeout`, `-verbose`는 없다. lock 대기는 15초다.
- 남은 migration보다 큰 N은 아무것도 적용하지 않고 실패한다. Go는 적용한 뒤 실패한다.
- 오류에 SQL 전문 대신 file 이름과 줄 번호를 적는다.
- `-version`은 이 도구의 version이다.

# 주 DB 자동 승격 계약 (앱 관점, 도구 무관)

앱(`libs/go/dbx`, operator-dashboard, 모든 DB 클라이언트)은 아래 세 가지만 가정한다. 승격 도구(Patroni 등)가 무엇이든 이 세 가지를 지키면 앱 변경 없이 동작한다.

1. **새 주 DB 발견**: 새 주 DB는 항상 다중 호스트 DSN의 호스트 중 하나다.
   `postgres://…@db-main,db-a1,db-a2/jammy?target_session_attrs=read-write`
   앱은 연결이 끊기면 같은 DSN으로 다시 연결하고, libpq/pgx가 쓰기 가능한 호스트를 고른다. 대기 DB의 `pg_hba.conf`는 앱 role 접속을 허용해야 한다(읽기 전용 거절로 다음 호스트로 넘어가기 위함).
2. **동기 복제 보장 유지**: 승격 전후 모두 커밋은 `db_a1`, `db_a2` 중 최소 1대에 동기 반영된다(`synchronous_standby_names = ANY 1 (db_a1, db_a2)` 또는 같은 보장). 승격 후보는 동기 반영된 대기 DB뿐이므로 응답받은 커밋은 승격 뒤에도 남는다.
3. **옛 주 DB 재합류**: 옛 주 DB는 다시 켜질 때 `pg_rewind`로 새 주 DB의 replica가 되며, 쓰기를 받지 않는다.

비고: 응답을 받지 못한 커밋은 남을 수도 있다. 앱은 `Idempotency-Key`(Task 3)로 재시도해 중복을 막는다.

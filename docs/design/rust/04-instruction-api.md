# instruction-api Rust 설계

## 유지하는 계약

- HMAC 서명 대상, header 이름 설정, 오류 본문(`application/problem+json`), 상태 코드는 Go와 같다.
- Header 검증이 실패하면 body를 읽지 않고 `Connection: close`로 끝낸다.
- 같은 `instruction_id`와 같은 body는 200, 다른 body는 409다. `Idempotency-Key`가 있으면 `(HMAC key ID, key)`로 처음 저장한 지시를 돌려준다.
- 지시와 `instruction.received` 사건은 한 SQL 문장으로 저장한다.
- `WRITE_FENCE`는 transaction 시작과 commit 직전에 확인한다.
- Connection 대기 2초, transaction 5초, header 5초, body 10초, 유휴 connection 60초 제한을 둔다.

## 직렬 구간과 바꾸는 것

| 구간 | Go | Rust |
|---|---|---|
| Commit 직전 fence 확인 | process 전체 mutex를 잡은 채 DB 왕복 1회. 동시 쓰기가 이 구간에서 한 줄로 선다 | 각 transaction이 자기 connection으로 동시에 확인한다. Mutex는 cache 값을 바꿀 때만 잡는다 |
| Transaction 시작의 fence 확인 | cache가 만료되면 mutex 안에서 한 번 조회 | 같다. 한 요청만 조회하고 나머지는 결과를 같이 쓴다 |

Commit 직전 확인은 매번 DB를 새로 읽으므로 동시에 실행해도 판정이 약해지지 않는다. Cache에는 가장 늦게 시작한 조회 결과만 남긴다.

`libs/go/leasefence`를 쓰는 다른 서비스(ingest direct-db, processor)도 공통 crate를 통해 같은 효과를 받는다.

## 취소와 connection

요청 처리는 별도 task에서 끝까지 실행한다. Client가 끊어도 저장 중인 transaction을 중간에 버리지 않으며, 재시도는 `instruction_id`나 `Idempotency-Key`로 같은 결과를 받는다.

`dbx::Checkout`은 정상으로 끝난 connection만 pool에 돌려준다. Timeout, 오류, panic으로 끝나면 connection을 닫는다. Rust에서는 future를 버려도 서버의 query가 멈추지 않으므로, 돌려주면 다음 요청이 앞 요청의 lock 대기를 이어받는다.

## Go와 다른 점

- JSON 문자열에 짝이 없는 surrogate(`\ud800`)가 있으면 422다. Go는 U+FFFD로 바꿔 저장한다.
- 시간대 offset `+24:00`과 `+23:60`은 422다. Go의 `time.Parse`는 받아들인다. 둘 다 RFC 3339 위반이다.
- Decode한 ID가 UTF-8이 아니면 404다. Go는 PostgreSQL 오류를 거쳐 503을 준다.
- Panic log에 stack을 넣지 않는다. Panic 위치는 stderr에 남는다.

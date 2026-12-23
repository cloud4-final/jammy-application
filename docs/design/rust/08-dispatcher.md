# dispatcher Rust 설계

## 유지하는 계약

- PostgreSQL advisory lock을 가진 프로세스 하나만 명령을 보낸다. Lock은 leader connection의 session에 묶인다.
- `LEASE_MODE=dynamodb`이면 site lease도 있어야 보낸다. 마지막 갱신이 `LEASE_FENCE_SECONDS`를 넘으면 전송과 SQS 처리를 멈추고 fence를 기록한다.
- 명령 ID는 전송 전에 저장한다. 다음 leader는 `pending` 명령을 같은 ID로 다시 보낸다.
- 전송 결과는 cycle 제한 시간이 지나도 기록한다. 기록하지 못한 명령은 다시 나가기 때문이다.
- SQS 메시지는 서명을 확인하고 DB에 저장한 뒤에만 지운다.
- 순번 배분은 commit 직전에 leader 세대와 lease를 다시 확인한다.

## 직렬 구간 줄이기

모든 쓰기는 leader connection 하나를 지난다. 이 connection은 직렬 구간이며 fencing 때문에 나눌 수 없다. 따라서 connection 수를 늘리지 않고 왕복 횟수를 줄인다.

| 동작 | Go 왕복 | Rust 왕복 |
| --- | --- | --- |
| 명령 하나의 전송 표시 | 4 (`SELECT 1`, `BEGIN`, `UPDATE`, `COMMIT`) | 1 |
| 명령 하나의 결과 기록 | 4 | 1 |
| SQS 메시지 하나 저장 | 상태 확인 2 + transaction 3 | 1 |
| 자산 N개의 명령 저장 | N개 문장 batch | 문장 하나 |
| Control event 하나 전의 lease 확인 | 1 | 0 |

방법은 두 가지다.

1. SQL 문장이 하나면 `BEGIN`과 `COMMIT`을 보내지 않는다. 문장 하나는 그 자체로 transaction이다.
2. 문장 하나짜리 쓰기는 `RwLock`의 읽기 잠금을 잡는다. 동시 전송 8개의 쓰기가 connection 하나 위에서 pipelining된다. 문장이 여럿인 배분 transaction과 leader 해제만 쓰기 잠금을 잡는다.

`SELECT 1`로 connection을 확인하는 일은 cycle마다 한다. 전송 직전에는 memory의 세대, epoch, 갱신 시각만 본다. Connection이 끊겼으면 바로 뒤의 `UPDATE`가 실패하므로 명령은 나가지 않는다.

모든 쓰기는 세대를 인자로 받는다. Lock을 잃고 다시 얻은 프로세스의 이전 작업은 새 세대의 connection을 쓸 수 없다.

## Lease 갱신과 DB 분리

Go는 lease를 갱신하기 전에 leader connection에서 `SELECT 1`을 기다린다. 긴 SQL이 돌면 갱신도 늦어진다. Rust는 memory의 세대만 보고 DynamoDB를 먼저 갱신한다. 갱신 사실을 DB에 적을 때만 connection을 쓴다.

Lease 상태는 짧게 잡는 `std::sync::Mutex`에 둔다. 이 lock을 잡은 채 `await`하지 않는다. 순서가 필요한 게시 작업만 별도의 async lock으로 직렬화한다.

## Task 구성

| Task | 역할 |
| --- | --- |
| main | Cycle: lock 확인, 배분, 전송, 만료, 순번, 준수 판정 |
| renew | DynamoDB lease 갱신 |
| fence | 100 ms마다 갱신 시각 확인 |
| drain | SQS 20초 long poll |
| relay | Control event를 JetStream으로 게시 |

동시 전송 8개는 별도 task가 아니라 cycle 안의 `buffer_unordered(8)`로 처리한다. 기다리는 일이 대부분이라 thread를 더 쓸 이유가 없다.

## 막힌 명령 건너뛰기

이미 줄이고 있는 발전소만 가리키는 명령은 기다려야 한다. 이런 명령을 만나면 그 cycle에서는 다시 고르지 않고 다음 명령으로 넘어간다. 앞의 명령 하나가 뒤의 명령을 모두 막지 않는다.

Cycle 끝에 기다리는 명령 수와 가장 오래 기다린 시간을 `jammy_dispatcher_pending_instructions`, `jammy_dispatcher_oldest_pending_seconds`로 내보낸다. Leader가 아니면 0이다.

## 취소 처리

Go에서 context가 취소되면 pgx가 connection을 닫고 leader lock도 사라진다. Rust에서 future를 버리면 connection은 남고 `ROLLBACK`이 뒤에 붙는다. 그래서 제한 시간을 넘긴 단계는 leader 상태를 믿을 수 없다고 보고 leader를 놓는다. 서버에 남은 SQL은 `statement_timeout`이 끝낸다.

## Go와 다른 점

- 성공한 명령의 metric에 빈 `reason=""` label이 붙는다. Prometheus는 빈 label을 없는 것으로 본다.
- Log에 `error_type`이 없다. Go type 이름이라 대응하는 값이 없다.
- Control event의 `data`는 PostgreSQL이 준 JSON text를 그대로 쓴다. 공백이 남지만 값은 같다.
- 준비 상태가 아닌 memory 상태로 relay를 막는다. 이전 leader가 1초쯤 더 게시할 수 있지만 `Nats-Msg-Id`가 같아 중복은 제거된다.

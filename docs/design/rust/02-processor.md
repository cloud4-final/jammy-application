# processor Rust 설계

## 유지하는 계약

- Durable pull consumer 이름, filter, `ACK_WAIT`, `MAX_ACK_PENDING`, `MaxDeliver`는 Go와 같다.
- DB commit이 끝난 뒤에만 ACK한다. ACK가 실패해도 `jammy.processed_batches` claim이 중복 집계를 막는다.
- Claim은 `batch_id` 순서로 잡고, 같은 시각의 최신값은 전달 순서로 정한다.
- 묶음 commit이 실패하면 batch마다 따로 다시 시도한다. 혼자 실패한 batch만 마지막 전달에서 `TERM max_deliver`가 된다.
- Fence가 걸린 pod은 ready 상태를 유지하고 pull하지 않는다.

## 바꾸는 것

| 구간 | Go | Rust |
|---|---|---|
| Claim | batch마다 `INSERT` 왕복 1회 | 정렬한 배열 하나를 `unnest`로 `INSERT`, 왕복 1회 |
| `summary_1m` | key마다 문장 1개를 묶어 전송 | 배열 한 문장 |
| `over_capacity` | 사건마다 왕복 1회 | 배열 한 문장 |
| Consumer 상태 조회 | fetch마다 왕복 1회 | 최대 1초에 1회 |
| Decode | 한 goroutine에서 차례로 | 1 MiB를 넘는 묶음은 blocking pool로 옮겨 I/O thread를 비운다 |

Fetch 64건의 commit은 Go에서 64회 넘게 왕복한다. 왕복이 순서대로 쌓이므로 처리량은 CPU가 아니라 DB 지연이 정한다. Core를 늘려도 이 구간은 빨라지지 않는다.

## 시간 제한

Transaction이 제한 시간을 넘기거나 실패하면(fence 거절은 제외) 그 connection을 pool에서 빼고 닫는다. 응답하지 않거나 서버가 끊은 connection을 다음 작업이 받지 않게 한다.

## 이번에 하지 않는 것

Commit 중에 다음 묶음을 미리 가져오는 구조는 넣지 않는다. Fence가 걸렸을 때 들고 있는 메시지가 두 배가 되고 `ACK_WAIT` 예산도 나눠 써야 하므로, 먼저 왕복 감소의 효과를 측정한다.

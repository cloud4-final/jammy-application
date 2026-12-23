# replayer Rust 설계

Site B가 `raw-b`에 모은 batch를 A 복구 뒤 A ingest로 다시 보내는 Job이다. 대상 코드는 `apps/replayer-go`, 새 코드는 `rust/crates/replayer`다.

## 유지하는 계약

- 환경 변수, `replayer`, `replayer selected`, `replayer reconcile`의 인자와 exit code(0 정상, 2 불일치, 1 오류)
- receipt JSON과 KV bucket. Go가 남긴 receipt를 Rust가 그대로 재사용한다
- 순서: receipt 저장, 그다음 ACK. `raw-b`에서는 아무것도 지우지 않는다
- POST마다 직전에 DynamoDB lease를 읽는다. holder, epoch, 만료 중 하나라도 다르면 중단한다. lease에 쓰지 않는다
- selected mode는 모든 원본을 검증한 뒤 첫 POST를 보낸다. consumer를 만들지 않는다
- 좁힌 NATS 권한(`STREAM.INFO`, `STREAM.MSG.GET`, `DIRECT.GET`, 지정 KV key)만으로 동작한다
- image 경로 `/replayer`, `/replayer-selected`, `/bin/sh`, `aws_signing_helper`

## 병렬 처리

| 구간 | 결정 | 이유 |
| --- | --- | --- |
| 재전송 POST | 직렬 유지 | 순서, rate limit, POST 전 lease 확인이 계약이다. 병렬화하면 lease를 잃은 뒤 나가는 요청이 늘어난다 |
| selected 원본 검증 | 8개 동시 읽기, 순서 유지 | 읽기 전용이다. 왕복 시간만 줄인다 |
| reconcile batch 판정 | 8개 동시, 출력 순서 유지 | batch마다 NATS, KV, DB 왕복이 있다. KV와 DB는 함께 요청한다 |
| Parquet 읽기 | file 4개 동시, `event_id` column만 | CPU와 disk 작업이라 `spawn_blocking`에서 돈다 |

## Go와 다른 점

- 종료 신호는 대기 지점에서만 확인한다. 이미 보낸 POST는 receipt까지 저장하고 멈춘다. Go는 POST 뒤 취소되면 receipt를 잃어 다음 실행에서 duplicate, 즉 `UNVERIFIED`가 된다.
- `jammy_replayer_pending`은 message metadata와 fetch 결과로 갱신한다. scrape마다 consumer info를 부르지 않는다.
- 원본은 `STREAM.MSG.GET`으로 stream leader에서 읽는다. Go는 `allow_direct`이면 replica에서 읽을 수 있다.
- Parquet에 `event_id` column이 없으면 오류다. Go는 빈 값으로 읽는다.
- `REPLAY_TARGETS`의 fragment를 거부한다.

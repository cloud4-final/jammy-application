# ingest 설계

## 유지하는 동작

- JetStream 저장 ACK 또는 DB commit 뒤에만 `202`를 준다.
- 검사 순서: drain/ready, lease gate, 동시 요청 수, 예약 byte, body 읽기. 앞 네 단계는 body를 읽기 전에 거절한다.
- 발행 재시도는 같은 `Nats-Msg-Id`를 쓴다. 시간이 초과된 시도 뒤의 duplicate ACK는 새 저장으로 보고한다.
- Interest stream과 consumer는 만들지 않는다. 확정 오류만 readiness를 내린다.

## 구조

- body, 압축 해제 결과, event payload는 `Bytes`로 공유한다. protobuf payload를 event마다 복사하지 않는다.
- 전부 유효한 protobuf batch는 받은 byte를 그대로 발행한다.
- 압축 해제와 검증은 요청 task 안에서 한다. 1 MiB를 넘는 batch만 `spawn_blocking`으로 옮긴다. 평소 batch(약 256 KiB)는 thread를 바꾸는 비용이 더 커서 그대로 처리한다.
- 격리 event는 먼저 모두 발행하고 ACK를 함께 기다린다.

## 메모리 한도

예약식은 Go와 같다(`1 MiB + 2 x wire + 4 x decoded`). 계약에 있는 429 동작이 바뀌지 않게 하기 위해서다.

# plantsim Rust 설계

발전소 gateway를 흉내 내는 시험 도구다. dispatcher의 epoch fencing을 받는 쪽 기준이라 규칙이 정확해야 한다. 대상 코드는 `tools/plantsim`, 새 코드는 `rust/crates/plantsim`이다.

## 유지하는 계약

- `POST /v1/commands`, 64 KiB 제한, JSON 문서 하나, 응답 `acked`, `stale_epoch`, `error`, `invalid_body`, `not_leader`
- 같은 `command_id`에는 같은 결과를 돌려준다
- 낮은 epoch는 409. 실패하거나 취소된 명령은 epoch를 올리지 않는다
- `max_epoch.json`을 ConfigMap에 저장한 뒤에만 `acked`를 보낸다. 저장 실패는 503이고 결과를 기록하지 않는다
- Lease를 가진 replica만 처리한다. 나머지는 leader에게 한 번만 전달한다
- metric 이름과 label, server span

## 병렬 처리

Go는 전역 mutex를 쥔 채 ConfigMap을 저장한다. Site 전환 때는 모든 asset의 epoch가 한꺼번에 오르므로 asset 수만큼 Kubernetes API 왕복이 줄을 선다. ConfigMap은 어차피 객체 하나다.

저장 중에 도착한 명령은 원하는 epoch를 모아 두고, 다음 저장 한 번이 모두를 담는다(group commit). 저장된 뒤에만 각자 `acked`를 받는다. asset 200개를 동시에 보낸 시험에서 저장은 3회 이하다. 메모리 상태의 lock은 I/O를 기다리는 동안 쥐지 않는다.

## Go와 다른 점

- 위 group commit. 저장을 기다리다 끊긴 명령의 epoch가 다음 저장에 포함될 수 있다. epoch는 dispatcher가 이미 발급한 값이라 fencing 방향으로만 작용한다.
- 전달할 때 body를 64 KiB까지 읽은 뒤 보낸다. 더 크면 follower가 바로 400을 낸다.
- 설정 오류는 JSON log 대신 다른 서비스처럼 stderr 한 줄이다.
- Lease election과 Kubernetes client는 portal-publisher와 같은 `jammy-common` 코드를 쓴다.

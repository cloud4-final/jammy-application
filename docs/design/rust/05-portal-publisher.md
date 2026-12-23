# portal-publisher Rust 설계

## 유지하는 계약

- 닫힌 분을 순서대로 하나씩 올린다. 분 경계에서 10초 뒤에 시작하고, 실패한 분은 1, 2, 4초로 늘려 최대 30초 간격으로 다시 시도한다.
- 두 단계로 올린다. 모든 tenant의 `1m/{YYYYMMDDHHMM}.json`이 끝난 뒤에만 `latest.json`을 바꾼다. 단계마다 동시에 최대 8개를 올린다.
- 업로드 5초, query 10초, connection 대기 2초 제한을 둔다.
- `LEADER_ELECTION=kubernetes`이면 `coordination.k8s.io/v1` Lease를 가진 replica만 올린다. Lease 15초, 갱신 기한 10초, 재시도 2초다. Go replica와 같은 Lease를 두고 경쟁할 수 있도록 필드와 의미를 `client-go`와 맞춘다.

## Leader 교체

| 상황 | Go (`client-go`) | Rust |
|---|---|---|
| 종료 | Lease를 놓은 뒤에도 작업 goroutine이 잠시 남을 수 있다 | 작업 future를 버린 다음 Lease를 놓는다 |
| 다른 replica가 Lease를 가져감 | 갱신 기한 10초가 지날 때까지 작업을 계속한다 | 확인한 즉시 작업을 멈춘다 |
| API server 응답 없음 | 마지막 갱신 뒤 최대 12초에 멈춘다 | 마지막 갱신 뒤 10초에 멈춘다 |

Go는 작업 goroutine이 `ctx`를 확인해야 멈춘다. Rust는 future를 버리면 다음 `await`에서 멈추므로 작업과 Lease의 수명을 한 `select!`에 묶는다.

이미 보낸 PUT은 취소할 수 없다. 새 leader는 같은 key에 같은 분을 다시 쓰므로 결과는 유지된다.

## Kubernetes client

`kube` crate를 쓰지 않는다. 필요한 호출은 Lease 하나의 `GET`, `POST`, `PUT`뿐이다. Token file은 요청할 때마다 읽어 갱신된 token을 쓴다. `resourceVersion`이 맞지 않으면 API server가 409로 거절하므로 두 replica가 동시에 가져갈 수 없다.

## Go와 다른 점

- 소수부가 없는 실수를 `12`가 아니라 `12.0`으로 쓴다. JSON 값은 같다.

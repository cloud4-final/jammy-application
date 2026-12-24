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

## AWS 게시

`PORTAL_AWS_BUCKET`을 주면 Garage와 별도로 AWS S3에도 올린다. AWS의 `latest.json`은 두 거점이 함께 쓰므로 나중에 온 옛 값을 막아야 한다.

- 자격 증명은 `PORTAL_AWS_PROFILE`의 `credential_process`(IAM Roles Anywhere)만 쓴다. Garage용 환경 변수, endpoint, CA는 AWS client에 넘기지 않는다.
- DynamoDB `db-primary` lease의 `epoch`을 읽는다. 자기 거점이 가진 lease가 아니거나 만료됐으면 올리지 않는다.
- `latest.json`은 읽은 `ETag`를 조건으로 바꾼다. `epoch`과 `as_of`가 뒤로 가는 쓰기는 하지 않는다. 충돌하면 다시 읽고 최대 4번 시도한다.
- 새 epoch의 leader가 더 최신인 옛 epoch 값을 만나면 `epoch`만 올린다. 옛 leader의 다음 쓰기는 실패한다.
- Tenant 8개를 동시에 올린다. Tenant 하나에 4초, 전체에 20초 제한을 둔다. 실패한 tenant는 자기 순서만 막는다.
- 실패한 분은 최대 60분까지 memory에 두고 순서대로 다시 올린다.
- Garage가 있으면 AWS 결과는 게시 결과에 영향을 주지 않는다. AWS만 쓰면 AWS 결과가 게시 결과다.
- Garage가 실패해도 AWS에 올라간 분은 끝난 것으로 보고 다음 분으로 넘어간다. 다음 분이 닫히기 전까지는 같은 분을 Garage에 다시 올린다. 그래서 장애 동안의 분은 AWS에만 남을 수 있다.

## 사본 읽기

`PORTAL_RELAY_ADDR`를 주면 모든 replica가 AWS에 올린 tenant view를 HTTP로 읽어 준다. Garage가 멈췄을 때 `portal-web`이 여기서 읽는다.

- AWS 자격 증명은 쓰기 권한이 있으므로 사용자가 접속하는 `portal-web`에 주지 않는다. `latest.json`과 1분 view만 읽을 수 있다.
- 인증이 없다. NetworkPolicy로 `portal-web`만 접근하게 한다.
- Garage가 멈춰도 이 경로는 살아 있어야 하므로 readiness에서 Garage 검사를 뺀다.

## 실시간 게시

`PORTAL_LIVE_INTERVAL_SECONDS`를 주면 `_live/now.json.gz` 객체 하나에 모든 tenant의 현재값과 최근 1분 집계를 올린다. 분 게시와 같은 leader 수명 안에서 동시에 돌며, 한 번에 4초 제한을 둔다. 한 번 실패해도 다음 주기에 새 값으로 다시 올린다.

## Kubernetes client

`kube` crate를 쓰지 않는다. 필요한 호출은 Lease 하나의 `GET`, `POST`, `PUT`뿐이다. Token file은 요청할 때마다 읽어 갱신된 token을 쓴다. `resourceVersion`이 맞지 않으면 API server가 409로 거절하므로 두 replica가 동시에 가져갈 수 없다.

## Go와 다른 점

- 소수부가 없는 실수를 `12`가 아니라 `12.0`으로 쓴다. JSON 값은 같다.

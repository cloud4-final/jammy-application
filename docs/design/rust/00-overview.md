# Go 서비스 Rust 전환 설계

2026-12-22. 결정: 배포 서비스와 도구를 모두 Rust로 옮긴다. 서비스마다 설계, 구현, 검증을 따로 끝낸다.

## 원칙

1. **외부 계약은 그대로 둔다.** HTTP, NATS header, DB schema, Parquet schema, 환경 변수, metric 이름, log field, image 이름을 바꾸지 않는다. 기준은 `contracts/`다.
2. **판정자는 Go로 남긴다.** `tests/e2e`와 `contracts/testdata`는 마지막 서비스가 끝날 때까지 Rust로 옮기지 않는다. 구현과 시험이 같은 실수를 공유하지 않게 하기 위해서다.
3. **이미지 단위로 교체한다.** Go 코드는 해당 서비스가 운영에서 검증된 뒤 지운다. 되돌리기는 이전 Go image tag다.
4. **언어 교체와 구조 변경을 구분한다.** 구조 변경은 각 서비스 문서에 따로 적고, 성능 비교는 {Go, Rust} x {기존 구조, 새 구조}로 한다.

## 구성

- `rust/`: Cargo workspace. `crates/common`은 `libs/go` 대응, 서비스마다 crate 하나.
- Protobuf는 `contracts/proto`에서 build 때 생성한다. `protoc` 설치는 필요 없다(`protox`).
- 런타임은 tokio, worker 수는 `TOKIO_WORKER_THREADS`로 조정한다. 기본값은 cgroup CPU limit을 반영한 가용 CPU 수다.
- 오래 도는 CPU 작업(큰 zstd, Parquet)은 `spawn_blocking`과 semaphore로 동시 수를 제한한다. core pinning은 하지 않는다.
- 운영 image는 `linux/amd64`, UID 65532, distroless다.

## 달라지는 관측

- `go_*` metric은 없어진다. 이를 쓰는 dashboard와 alert를 배포 전에 확인한다.
- `GOMEMLIMIT`과 `ADMIN_PPROF`는 효과가 없다.

## 시간 제한과 connection

- 응답 하나는 정한 시간 안에 끝나야 한다. 받는 쪽이 멈추면 connection을 닫는다. SSE 응답만 예외이며, 쓰기 한 번마다 제한을 둔다.
- Admin port도 요청 header 5초, 응답 5초, 유휴 60초 제한을 둔다.
- 제한 시간을 넘겼거나 실패한 DB 작업의 connection은 pool에 돌려주지 않고 닫는다. Rust는 future를 버려도 server의 query가 계속 돈다. 이 connection을 다시 쓰면 다음 작업이 앞 작업을 기다린다.
- 5초마다 끊긴 connection과 30분이 지난 connection을 정리하고 `DB_POOL_MIN`까지 채운다.
- `sslmode=verify-ca`는 CA만, `verify-full`은 이름까지 확인한다. `sslrootcert`가 없으면 system CA를 쓴다.

## 빌드와 배포

- 모든 service image는 `rust/Dockerfile` 하나로 만든다. 입력은 `SERVICE` 하나다: `docker build -f rust/Dockerfile --build-arg SERVICE=ingest-go .`
- image 이름은 그대로다(`ingest-go` 등). Chart, Compose, 서명, SBOM, 배포 절차를 바꾸지 않기 위해서다. 이름의 `-go`는 전환이 끝난 뒤 따로 정한다.
- amd64와 arm64는 QEMU 없이 cross compile한다. C 코드가 있는 의존성(aws-lc, zstd) 때문에 대상 platform의 gcc가 필요하다.
- `cargo auditable`이 의존성 목록을 binary에 넣는다. Go는 이 정보를 기본으로 넣지만 Rust는 안 넣는다. 없으면 Trivy와 SBOM이 crate를 못 보고, 취약점 검사가 항상 통과한다.
- CI의 `rust` job은 `fmt`, `clippy`, 전체 test를 실행한다. E2E job은 Rust image로 Compose를 띄우고 Go 시험으로 판정한다.
- `rust/`가 바뀌면 service image를 모두 다시 만든다. Go처럼 service 단위로 나누려면 crate 의존 관계를 workflow에 적어야 하고, 틀리면 낡은 image가 나간다.
- Go Dockerfile과 source는 운영 검증이 끝날 때까지 남긴다.

## 순서

| 순서 | 서비스 | 이유 |
| --- | --- | --- |
| 1 | common, ingest | 공통 계약과 가장 단순한 고부하 경로 |
| 2 | processor, archiver | 직렬 구간 제거 효과가 크다 |
| 3 | instruction-api, operator-dashboard, portal-publisher, portal-web | 읽기와 접수 경로 |
| 4 | dispatcher, replayer | 제어와 DR 경로. 실패 비용이 가장 크다 |
| 5 | migrate, plantsim, ssh-login | 도구 |

`evt-relay`는 운영에 배포되지 않았다. 삭제 여부를 정하기 전까지 옮기지 않는다.

`tools/payloadgen`은 Go로 남긴다. 서비스가 아니라 Go E2E가 package로 쓰는 시험 입력 생성기다(원칙 2).

## 서비스 완료 조건

- `contracts/testdata`의 해당 사례 통과
- Go 시험 목록과 대응하는 Rust 시험 통과. 빠진 항목은 서비스 문서에 적는다
- Rust image로 바꾼 Compose에서 Go E2E 통과
- `cargo fmt --check`, `cargo clippy -D warnings` 통과

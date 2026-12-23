# JAMMY 애플리케이션

JAMMY의 데이터 수집, 처리, 보관과 제어 서비스를 담은 저장소입니다.

| 경로 | 내용 |
| --- | --- |
| `rust/` | 배포하는 서비스와 도구의 Rust 코드. 설계는 [docs/design/rust](docs/design/rust/00-overview.md) |
| `apps/`, `libs/`, `tools/` | 같은 서비스의 Go 코드. 되돌리기용으로 운영 검증이 끝날 때까지 유지 |
| `contracts/` | 환경 변수, API, DB, 메트릭 및 데이터 계약 |
| `deploy/compose/` | 로컬 개발용 Docker Compose 구성 |
| `tests/` | E2E 테스트 |
| `docs/backend/`, `docs/plans/` | 운영 가이드, 구현 계획 |

## 빌드와 테스트

Rust 1.100.1, Go 1.27.5, Node.js와 Docker를 준비합니다. Go는 E2E와 계약 검사에, `node`는 운영자 화면 test에 씁니다.

```sh
go build ./...
go test -race ./...
(cd rust && cargo test --workspace)
docker build -f rust/Dockerfile --build-arg SERVICE=ingest-go .
```

## 설치

Kubernetes 배포(Helm chart, `site-values`, 모니터링 chart)는 [jammy-k8s](https://github.com/cloud4-final/jammy-k8s)로 분리되었습니다. 운영 사이트의 `helm upgrade` 명령은 [jammy-k8s README](https://github.com/cloud4-final/jammy-k8s#배포-명령-운영-중인-release-갱신)를 따릅니다. 새 클러스터 설치 절차는 [docs/backend/HANDOVER.md](docs/backend/HANDOVER.md)에 있습니다.

팀 계약은 [jammy-docs](https://github.com/cloud4-final/jammy-docs), Kubernetes 배포·운영은 [jammy-k8s](https://github.com/cloud4-final/jammy-k8s), 인프라와 Terraform 구성은 [jammy-5th](https://github.com/cloud4-final/jammy-5th), 관측 스택은 [jammy-observability](https://github.com/cloud4-final/jammy-observability)에 있습니다.

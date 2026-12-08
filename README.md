# JAMMY 애플리케이션

JAMMY의 데이터 수집, 처리, 보관과 제어 서비스를 담은 저장소입니다.

| 경로 | 내용 |
| --- | --- |
| `apps/`, `libs/`, `tools/` | 애플리케이션, 공통 라이브러리, 개발 도구 |
| `contracts/` | 환경 변수, API, DB, 메트릭 및 데이터 계약 |
| `deploy/compose/` | 로컬 개발용 Docker Compose 구성 |
| `loadtest/`, `tests/` | 부하 및 E2E 테스트 |
| `docs/backend/`, `docs/design/`, `docs/measurements/` | 운영 가이드, 설계, 측정 결과 |

## 빌드와 테스트

가져온 애플리케이션 트리에서 Go 1.27.4, Python 3.14, uv 0.12.24를 준비합니다.

```sh
go build ./...
go test ./libs/go/...
uv run pytest libs/py -q
```

## 설치

Kubernetes 배포(Helm chart, `site-values`, `ops/` 스크립트)는 [jammy-k8s](https://github.com/cloud4-final/jammy-k8s)로 분리되었으며, 인수인계 절차는 [docs/backend/HANDOVER.md](docs/backend/HANDOVER.md)에 있습니다.

```sh
git clone https://github.com/cloud4-final/jammy-k8s.git
helm upgrade --install jammy-platform jammy-k8s/deploy/helm/jammy-platform \
  --namespace jammy --create-namespace \
  -f jammy-k8s/deploy/helm/jammy-platform/values-mvp.yaml \
  -f ./site-values.yaml --set-string global.image.tag="$IMAGE_TAG"
```

팀 계약은 [jammy-docs](https://github.com/cloud4-final/jammy-docs), Kubernetes 배포·운영은 [jammy-k8s](https://github.com/cloud4-final/jammy-k8s), 인프라와 Terraform 구성은 [jammy-5th](https://github.com/cloud4-final/jammy-5th), 관측 스택은 [jammy-observability](https://github.com/cloud4-final/jammy-observability)에 있습니다.

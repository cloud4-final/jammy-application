# Task 11 Part C 검증 증거

## 구현

- Site B 승격, S3 Secret 조건과 비상 경로, epoch 검증/명시적 realign, fence 확인을 `ops/dr/promote-b.sh`와 `ops/dr/lib.sh`에 구현했다.
- Site A 재합류와 failback, `DR_A_LEASE_MODE=disabled` 경로, B 복구 절차, `old-writes-b.txt` 기록을 `ops/dr/demote-a.sh`에 구현했다. Live 환경 계약은 `ops/dr/env/live.sh`, operator 절차는 `ops/dr/RUNBOOK.md`에 기록했다.
- SQL 확인에서 `old_writes`는 coordinator가 제공한 §7 `old_db_rows` SQL과 A-side `clock`의 `T` 값을 사용했다. `dr_a_replicas_ready`에는 확인된 tag `/* dr:a_replicas_ready */`를 쓰며 stub은 `STUB_A_CASCADE=0`일 때 `f`, 그 외 `t`를 반환한다.

## TDD 기록과 검증

테스트 파일을 먼저 작성한 뒤 구현 전에 실행했다.

```text
Command: bash ops/dr/tests/test_promote_b.sh
Result: exit 1 (expected RED)
FAIL test_promote_order: exit 127, want 0
env: ops/dr/promote-b.sh: No such file or directory
```

구현 후 최종 검증:

```sh
bash ops/dr/tests/test_promote_b.sh && bash ops/dr/tests/test_demote_a.sh
```

Exit 0, promotion `11/11` 및 demote/failback `14/14` 성공. 총 25개의 `ok <name>` 줄이 출력됐다.

```sh
export PATH=$HOME/.cache/jammy-tools/t07bin:$HOME/.cache/jammy-tools/go/bin:$HOME/.cache/jammy-tools/bp-data-go-otel-lint/bin:$HOME/.cache/jammy-tools/bin:$PATH
HELM=$HOME/.cache/jammy-tools/bin/helm
shellcheck -x ops/dr/*.sh ops/dr/env/*.sh ops/dr/tests/*.sh
```

Exit 0, 출력 없음.

```sh
git diff --check && git diff --cached --check
```

Exit 0, 출력 없음. Live VM/cluster, SSH, Docker, k3d는 사용하지 않았다.

## Commit과 기준 branch

- 구현 commit: `928e6c04ef0d053b5c8e244f342df28e5fd93c13` — `feat(ops): site B promotion and site A rejoin/failback scripts with runbook`
- Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
- `origin/ha-dr/integration` fetch 결과는 `4a91533f1cadfb9a9a440cd7496bafb61590a6b5`였고, dispatch의 `a8eef3d`보다 앞선 상태였다. 요청대로 이 remote integration ref에서 branch를 만들었다. `5b47231`과 비교해 Task 1 변경이 추가되어 있었지만 Part C `ops/dr` 파일에는 겹침이 없었다.

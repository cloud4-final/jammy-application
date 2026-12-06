# Task 1 Part B Evidence

- 실행자: Codex, 파트 B 구현자
- 시각(KST): 2026-12-05 16:49 - 17:13
- 코드 커밋: `7c7ddce5c65550e0a9f24114f747f439c13991fe`
- 기준 커밋: `0124759b031bab1284044fc351f2a1a6e88a7cba` (`origin/ha-dr/integration`)
- 적용 범위: §3.7-3.8, §4.4-4.5, §5.1. 사이트 A/B에 접속하는 명령은 실행하지 않았다.

## 준비와 RED

- §5.1 체크섬 확인 및 설치:
  - k3d v5.8.3 바이너리: `8da468daa7dc7cf7cdd4735f90a9bb05179fa27858250f62e3d8cdf5b5ca0698` 일치, 출력 `k3d: OK`.
  - nats CLI v0.5.2 zip: `90a38da1afe0927635c0dd3b61be915dd85cf1b31cf6ff4ea27281b2a60e0435` 일치, 출력 `nats.zip: OK`.
  - Helm v4.3.2 tarball: `6f3421de3a8cc2ac578c8cfb33b8edde290dde2871bc1bab12e24f2e5caeaa90` 일치, 출력 `helm.tar.gz: OK`.
  - 버전 출력: `k3d version v5.8.3`, `0.5.2`, `v4.3.2+g8346aaa`.
- 테스트·fixture·chart를 먼저 붙여 넣고 구현 전 실행했다. 두 하네스 모두 예상대로 구현 스크립트 부재 때문에 실패했다(하네스 exit 1, 대상 스크립트 exit 127): NATS 로그는 `part-b-red-test-nats.log`, rollback 로그는 `part-b-red-test-rollback.log`.

## 구현 후 검증

- NATS 명령: `bash ops/nats/tests/test_test_discard.sh 2>"$LOGS/rehearsal-nats.stderr" | tee "$LOGS/rehearsal-nats.log"`.
  - exit 0, §4.4의 8개 PASS 줄 모두 출력: 잘못된 인자 거부, 두 스트림 변경, 상태 확인, 멱등성, 원복, baseline 불일치 실패와 원복.
- Rollback 명령: `bash ops/rollback/tests/test_site_a_app.sh 2>"$LOGS/rehearsal-rollback.stderr" | tee "$LOGS/rehearsal-rollback.log"`.
  - 완주한 한 실행에서 exit 0, §4.5의 9개 PASS 줄 모두 출력했다. 출력은 `rehearsal-rollback-attempt-2.log`에 보존했다. 검증값은 revision 2→3, Pod 2/2 Ready, 같은 manifest, probe 오류 0, 기대 history와 revision mark였다.
  - 반복 실행에서는 test preflight의 `kubectl wait`가 이전 revision Pod를 기다리는 중 timeout 또는 NotFound가 되는 실행이 있었고, 한 실행은 k3d가 API host port `64408` 충돌로 시작을 되돌렸다. 이 로그들은 각각 `rehearsal-rollback-attempt-1.stderr`, `rehearsal-rollback-attempt-3.stderr`, `rehearsal-rollback.stderr`에 있다. 완주한 실행과 재실행 사이에는 코드 동작 변경이 없었고, 계획에서 벗어나지 않았다.
- 정적 검사: `shellcheck -x ops/rollback/*.sh ops/rollback/tests/*.sh ops/nats/*.sh ops/nats/tests/*.sh`; 출력 없음, exit 0.
- 정리 확인: `docker ps -a --format '{{.Names}}' | grep -cE 'ha-dr-rollback|ha-dr-nats-test'` 출력 `0`(grep 자체는 매칭이 없어 exit 1). Part B 로그의 `password|secret|key=` 패턴 검사 결과도 일치 항목이 없었다.

## 원본 로그와 운영 상태

- 원본 로그 디렉터리: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs`
- 사용 로그: `part-b-red-test-nats.log`, `part-b-red-test-rollback.log`, `rehearsal-nats.log`, `rehearsal-nats.stderr`, `rehearsal-rollback-attempt-1.stderr`, `rehearsal-rollback-attempt-2.log`, `rehearsal-rollback-attempt-3.stderr`, `rehearsal-rollback.log`, `rehearsal-rollback.stderr`.
- 바뀐 운영 상태: 없음. 리허설은 로컬 NATS Compose와 자체 이름의 k3d 클러스터만 사용했다. 종료 후 `ha-dr-rollback` 및 `ha-dr-nats-test` 컨테이너 수는 0이었다.
- 원복: 격리 리허설 하네스의 EXIT trap으로 자체 Compose 볼륨과 자체 k3d 클러스터를 정리했다.

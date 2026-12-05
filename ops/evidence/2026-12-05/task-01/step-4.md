# Task 1 Step 4

- 실행자: live-step executor (Claude Sonnet 5.5)
- 시각(KST): 2026-12-05 21:42 - 21:59
- 커밋: 이 파일을 포함한 커밋(검사관은 `git log -1 --format=%H -- ops/evidence/2026-12-05/task-01/step-4.md`로 찾는다)
- 명령:
  - `bash ops/rollback/tests/test_site_a_app.sh`
  - task-01.md §6.5 Preflight P4 3-10 (임시 script 파일로 실행)
  - `KUBECONFIG_A=$HOME/.kube/site-a/kubeconfig ops/rollback/site-a-app.sh 2>&1 | tee $LOGS/step-4-rollback.log`
  - §6.5 확인 4개와 C-A3
- 첫 중단: P4-6 `compare.sh` 실행 중 executor shell이 exit 144로 종료. coordinator 통보: 다른 lead의 cleanup(pkill)이 원인. rollback 전이었고 live 변경 없음. coordinator 지시로 P4-3부터 P4-10까지 다시 실행함. 그 전 첫 P4 3-10 시도는 16443 tunnel이 없어 API 명령이 실패했다.
- 결과 요약:
  - P4-1: GRANTED (일치)
  - P4-2: PASS 줄 9개, exit 0 (일치)
  - P4-3: ok. 다른 lead가 연 기존 tunnel(pid 85585) 사용 (일치)
  - P4-4: 11, deployed (일치)
  - P4-5: diff 출력 없음, exit 0 (일치)
  - P4-6: compare.sh: no differences, exit 0 (일치)
  - P4-7: 20261205-082613F full error=false (일치)
  - P4-8: 20 200, 404, 404, 비정상 Pod 출력 없음 (일치)
  - P4-9: SAME (manifest 1534줄) (일치)
  - P4-10: 15 (일치)
  - script: exit 0
    - `REVISION_BEFORE=11 PODS_BEFORE=15/15`
    - `REVISION_AFTER=12 STATUS_AFTER=deployed PODS_READY=15/15 MANIFEST_SAME=yes`
    - `PROBE_TOTAL=360 PROBE_ERRORS=0 PROBE_COVERED_READY=yes`
    - `PROBE_CODES=200:360`
    - `site-a-app.sh: PASS`
  - history: `2:superseded 3:superseded 4:superseded 5:superseded 6:superseded 7:superseded 8:superseded 9:superseded 10:failed 11:superseded 12:deployed` (rev 2 남음, 11 superseded, 12 deployed) (일치)
  - 확인 Pod 명령: 출력 없음 (일치)
  - 확인 compare.sh: differences found, exit 1 (**불일치**). `hosts-state.json`의 `jammy-b2` `listen`에 아래 2줄 추가
    - `+ "udp 0.0.0.0:34571"`
    - `+ "udp 0.0.0.0:40257"`
    - 원인은 확인하지 않음
  - 5분 관찰: 5회 모두 20 200, 404, 404 (일치)
  - C-A3: PODS_UNCHANGED (일치)
  - 마지막 상태: 12 deployed
  - 적용한 §6.5 표 행: 6 (원복 없음, 멈춤). 판정: LIVE LOCK RELEASE Task 1 Step 4: REVERTED
- 원본 로그: /Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/step-4-rehearsal.log, step-4-rehearsal.stderr, step-4-preflight.log, step-4-pods-before.txt, step-4-pods-after.txt, step-4-history-before.txt, step-4-history-after.txt, step-4-rollback.log, step-4-checks.log
- tunnel: 이 executor의 tunnel은 남아 있지 않음. coordinator 지시로 pid 85585를 `kill 85585`로 닫음.
- 바뀐 운영 상태: release revision 12(내용은 11과 같음)
- 원복: 하지 않음 (R 실행하지 않음)

## Compare fix

- Cause: `compare.sh` saw transient UDP listeners in Linux's ephemeral-port range; the existing baseline captured them on five hosts, including `jammy-b2`.
- Code change: `ops/baseline/hosts-state-remote.sh` now excludes UDP ports 32768-60999 except 41641, 51820, and 51821, matching `task-01.md` §3.2 (commit `8dc7a4c`).
- Baseline normalization: reused the existing `hosts-state.json` without recollection and removed 24 matching entries. The original lines are listed in `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/baseline-udp-renormalize.txt`. Five affected arrays had the final retained JSON comma removed to keep the file valid.
- Compare run 1: `compare.sh: no differences`, exit 0.
- Compare run 2, started more than 3 minutes after run 1: `compare.sh: no differences`, exit 0.

# Task 1 Step 5

- 실행자: live-step executor (Claude Sonnet 5.5)
- 시각(KST): 2026-12-06 09:02 - 09:13
- 커밋: 이 파일을 포함한 커밋(검사관은 `git log -1 --format=%H -- ops/evidence/2026-12-05/task-01/step-5.md`로 찾는다)
- 명령:
  - task-01.md §6.6 Preflight P5 2-7, 실행, 확인 (명령 그대로. P5-1은 coordinator msg_6f9dbf98153f의 GRANTED)
  - `BASELINE_DIR="$BASE" ops/nats/test-discard.sh old 2>"$LOGS/step-5-edit.stderr" | tee "$LOGS/step-5-discard.log"`
  - site A kubectl: 자체 tunnel(`ssh -L 16444:10.11.10.1:6443`, pid 573)과 kubeconfig 사본. compare.sh에는 `KUBECONFIG_A`로 전달
- 결과 요약:
  - P5-1: GRANTED (일치)
  - P5-2: PASS 8줄 (일치). 첫 실행의 exit code는 zsh에서 `PIPESTATUS`가 비어 기록되지 않음. 변경 후 같은 격리 리허설을 다시 실행해 PASS 8줄, exit 0 확인
  - P5-3: new, new (일치)
  - P5-4: compare.sh: no differences, exit 0 (일치)
  - P5-5: 20 200, 404, 404, 비정상 Pod 출력 없음 (일치)
  - P5-6: -rwxr-xr-x (일치)
  - P5-7: FULL_BACKUP_LABEL=20261205-082613F, true, exit 0 (일치)
  - 실행: exit 0 (일치)
    - `RESULT raw-a1 discard=old num_replicas=3 max_bytes=5368709120 max_age=21600000000000 other_fields_unchanged=true OK`
    - `RESULT raw-a2 discard=old num_replicas=3 max_bytes=5368709120 max_age=21600000000000 other_fields_unchanged=true OK`
    - `test-discard.sh: raw-a1 raw-a2 discard=old verified`
  - 직접 읽기: (일치)
    - `{"name":"raw-a1","discard":"old","num_replicas":3,"max_bytes":5368709120,"max_age":21600000000000}`
    - `{"name":"raw-a2","discard":"old","num_replicas":3,"max_bytes":5368709120,"max_age":21600000000000}`
  - plain compare: exit 1, diff 4줄 (`-      "discard": "new",` / `+      "discard": "old",` 두 번씩) (일치)
  - 예외 compare: compare.sh: no differences, exit 0 (일치)
  - ingest 경고 수(--since=15m): a1=4, a2=4 (문서의 "0이 정상"과 다름. 아래 판정 참조)
  - 5분 관찰(09:08-09:12): 5회 모두 20 200, 404, 404. 비정상 Pod 출력 없음 (일치)

## ingest 경고와 lead 판정

- 문서는 "ingest는 기동할 때만 이 경고를 냄"이라고 적었으나 실제로는 10분 주기로 다시 검사해 출력한다. Pod 재기동은 0회(AGE 41h).
- --since=60m 확인: 변경 전 23:16-23:56Z 5주기 모두 `raw-aN`과 `quarantine-raw-aN`에 `field=replicas actual=3 desired=1`.
- 변경 후 첫 주기(00:06Z): `raw-aN`은 `field=replicas,discard actual=3,DiscardOld desired=1,DiscardNew`, `quarantine-raw-aN`은 `replicas`만. 새 필드는 discard 하나이고 새 stream은 없음.
- 표본(a1, 필드 발췌):
  - `23:56:26 WARN Stream config differs from desired; not modified stream=raw-a1 field=replicas actual=3 desired=1`
  - `00:06:27 WARN Stream config differs from desired; not modified stream=raw-a1 field=replicas,discard actual=3,DiscardOld desired=1,DiscardNew`
- coordinator에게 질의(msg_00614cf67447), lead 판정 A(msg_8b2025078bf9): 수와 원인을 기록하고 PASS. 조건(위 60m 확인)은 충족.
- 시험 모드 동안 10분마다 나오는 `Stream config differs`(discard)는 예상된 경고다.

## 이후 Task 실행자에게

Task 13 Step 2에서 `ops/nats/test-discard.sh new`로 해제할 때까지, 다른 운영 Step의 preflight "최신 기준선 compare exit 0"은 `ops/baseline/compare.sh --except ops/baseline/exceptions/test-mode.tsv "$BASE"`로 판정한다.

- 원본 로그: /Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/ 아래 step-5-rehearsal.log, step-5-rehearsal-recheck.log, step-5-preflight-compare.log, step-5-edit.stderr, step-5-discard.log, step-5-direct.log, step-5-compare-plain.log, step-5-compare-except.log, step-5-jammy-platform-ingest-a1.log, step-5-jammy-platform-ingest-a2.log, step-5-jammy-platform-ingest-a1-60m.log, step-5-jammy-platform-ingest-a2-60m.log, step-5-watch.log
- tunnel: pid 573 종료 확인
- 바뀐 운영 상태: raw-a1·raw-a2 `discard: old`(U22 시험 모드, Task 13 Step 2에서 원복)
- 원복: 하지 않음
- 판정: LIVE LOCK RELEASE Task 1 Step 5: PASS

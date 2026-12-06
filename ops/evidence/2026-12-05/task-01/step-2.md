# Task 1 Step 2

- 실행자: live-step executor (Claude Sonnet 5.5)
- 시각(KST): 2026-12-05 17:23 - 17:28
- 커밋: 이 파일을 포함한 커밋(검사관은 `git log -1 --format=%H -- ops/evidence/2026-12-05/task-01/step-2.md`로 찾는다)
- 명령:
  - task-01.md §6.3 격리 리허설과 제거(명령 그대로, db-main `sudo -n bash -s`)
  - Preflight P2 1-13 (명령 그대로)
  - `ssh -n jammy-main '<A2 watcher loop>' > $LOGS/step-2-watch.log` (백업 직전 시작, 종료 후 kill)
  - `ssh -o BatchMode=yes db-main 'cd /tmp && sudo -n -u postgres pgbackrest --stanza=jammy --type=full --process-max=1 --compress-level=1 backup' 2>&1 | tee $LOGS/step-2-backup.log`
  - §6.3 확인 명령
- 결과 요약:
  - 격리 리허설: PRECHECK_OK, exit 0, JSON t01 / 0 / ok / backup 1 / full / error false (일치)
  - 제거 확인: listen5435=0, proc=0, gone 4줄, units=0, `17 main 5432 online`만 (일치)
  - P2-1: GRANTED (일치)
  - P2-2: 1724 KST (일치)
  - P2-3: inactive, inactive (일치)
  - P2-4: 0, false (일치)
  - P2-5: f (일치)
  - P2-6: check exit 0 (일치)
  - P2-7: 73 GB (일치)
  - P2-8: 16 GB (일치)
  - P2-9: compare.sh: no differences, exit 0 (일치)
  - P2-10: 30080 `20 200`, 31801/31802 404, 404 (일치)
  - P2-11: N=4
  - P2-12: SZ=280178110, NEED_GB=1, 73 >= 10 및 16 >= 2 (일치)
  - P2-13: 0 (일치)
  - backup: exit 0, 8s (17:26:12 - 17:26:20) (일치)
  - watcher: 마지막 줄 `17:26:10 bad=0`, bad 최댓값 0, ABORT 없음. 백업이 10초 간격보다 짧아 표본은 1개. 종료 후 원격 loop 0개
  - status message: ok (일치)
  - full 수: N+1=5 (일치)
  - label / repo-key / error: 20261205-082613F / 1 / false, 날짜 20261205 = db-main UTC (일치)
  - step-2-info.json 비밀값 grep: 0 (일치)
  - 백업 후 compare: no differences, exit 0 (일치)
- 문서와 다른 점: 원복용 pkill 패턴이 A2 실행 명령줄과 매칭되지 않아 실행 전 질의함. coordinator 답에 따라 `pgbackrest --stanza=jammy --type=full .*backup` 사용(task-01.md 갱신됨). ABORT가 없어 실행되지 않음.

FULL_BACKUP_LABEL=20261205-082613F

- 원본 로그: /Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-01-logs/step-2-rehearsal.log, step-2-rehearsal-removal.log, step-2-full-count-before.txt, step-2-backup.log, step-2-watch.log, step-2-info.json
- 바뀐 운영 상태: repo1에 full 1개 추가 (P2-6 check의 WAL switch 1회)
- 원복: 하지 않음

# Task 10 Step 3 — local R3 node-stop experiment

## Commands and result

- Rebase and precheck: `git fetch origin && git rebase origin/ha-dr/integration`; Task 6 code/test greps; Docker port check; `docker compose ls | grep -c t10r3`.
- Rechecked Step 2 after rebase: focused unittest passed (1 test), `make helm-test` passed (109 tests), strict Helm lint passed (0 failed charts), and all seven rendered env values matched (count 2 each); the non-evidence diff contained only the expected two files.
- Built local ingest/processor/loadgen images; started the compose project with `TAG=0.1.0-t10r3 make up-split COMPOSE_LOCAL="docker compose -p t10r3 --project-directory deploy/compose -f deploy/compose/docker-compose.yml -f /Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-10/compose-r3/r3.override.yml"`; verified PostgreSQL seeding, readiness, R3 stream limits, reserved storage, and startup warnings.
- Ran the 20 MB/s precheck, reducing to 10 MB/s only if required by the plan; aligned ingest-a1 to the raw-a1 leader; killed that NATS node for 45 seconds during the 120-second fault run; analyzed gaps and event loss; ran Step 3.7 cleanup.
- Final RATE: 10 MB/s per ingest target.
- Failed node / raw-a1 leader: nats-3.
- Fault apply epoch ms: 1796496419627; revert epoch ms: 1796496466079.
- `analysis.json`:
{
  "apply_ms": 1796496419627,
  "revert_ms": 1796496466079,
  "targets": {
    "http://ingest-a1:8080": {
      "max_202_gap_s": 7.523,
      "status_in_window": {
        "202": 468,
        "503": 108
      },
      "accepted_events": 885000
    },
    "http://ingest-a2:8080": {
      "max_202_gap_s": 1.658,
      "status_in_window": {
        "202": 540,
        "503": 36
      },
      "accepted_events": 932000
    }
  },
  "accepted_events_total": 1817000,
  "summary": {
    "requests_by_status": {
      "202": 1817,
      "503": 305
    },
    "not_sent": 0,
    "generator_starved": 0
  },
  "gap_pass": false
}
- Raw-a1 leader change after apply: 1796496427603 leader=nats-2 delta_ms=7976.
- DB0: 2547000; DB1: 4593000; accepted_events_total: 1817000; lost: -229000; extra: 229000.
- Post-revert replicas passed: false; state: `[{"name":"raw-a2","leader":"nats","cur":[true,true]},{"name":"raw-a1","leader":"nats-2","cur":[true,false]},{"name":"quarantine-raw-a2","leader":"nats-2","cur":[true,false]},{"name":"quarantine-raw-a1","leader":"nats","cur":[true,true]}]`.
- Post-fault Stream config differs warning count: 0.
- Step 3 result before cleanup: FAIL gap_pass=false replicas=[{"name":"raw-a2","leader":"nats","cur":[true,true]},{"name":"raw-a1","leader":"nats-2","cur":[true,false]},{"name":"quarantine-raw-a2","leader":"nats-2","cur":[true,false]},{"name":"quarantine-raw-a1","leader":"nats","cur":[true,true]}].
- Task 6 merge commit used: 9a271842b55a0c13a81aa610456473538ef7c750.
- Step 3 is a measurement-only step with no application source commit; this Task 6 commit is the code commit exercised.

## Raw artifacts

- `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-10`
- Precheck logs: `precheck/loadgen-20.log`, `precheck/loadgen-10.log`, `precheck/streams.tsv`, `precheck/app-start.log`.
- Fault logs: `fault/loadgen.log`, `fault/analysis.json`, `fault/app.log`, `fault/nats_ts.jsonl`, `fault/loss.txt`, `fault/post-revert-replicas.json`.
- Command script: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-10/step-3.sh`.

## Live changes

- none

## Cleanup

- Step 3.7 results:
- Containers remaining for project t10r3: 0.
- Volumes remaining for project t10r3: 0.
- Image removal exit code: 0.
- Load generator source removed: yes.
- COMPOSE_PROJECT_NAME unset after cleanup.
- Final Step 3 result including cleanup: FAIL gap_pass=false replicas=[{"name":"raw-a2","leader":"nats","cur":[true,true]},{"name":"raw-a1","leader":"nats-2","cur":[true,false]},{"name":"quarantine-raw-a2","leader":"nats-2","cur":[true,false]},{"name":"quarantine-raw-a1","leader":"nats","cur":[true,true]}].

## Step commit

- `f6b07e71b0398d539ca6d4eedb761f9b89e8e50a` — `docs(evidence): record task 10 R3 node-stop test`

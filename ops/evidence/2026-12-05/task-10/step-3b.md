# Task 10 Step 3b: R3 node-stop re-run with ruling checks

- Code commit: c8298a4faec0079d2c0fa30e61d33aa259d54c97 (contains 9a27184). Raw: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-10/step-3b`. Script: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/task-10/step-3b/step-3b.sh`.
- RATE: 10 MB/s per target. Killed node (raw-a1 leader): nats-2.
- APPLY=1796510892195 REVERT=1796510938835. Leader change: 1796510899465 leader=nats delta_ms=7270.
- max_202_gap_s (recorded, not judged): ingest-a1=6.358 ingest-a2=4.34.
- status_in_window: [{"202":532,"503":46},{"202":542,"503":35}].
- requests_by_status (whole run): {"requests_by_status":{"202":2041,"503":81},"not_sent":0,"generator_starved":0}.
- accepted_events_total=2041000 DB0=849000 DB1=2936000 lost=-46000 extra=46000.
- stream_msgs=2936 first_seq_sum=2 warnings=0.

## Duplicate check (jammy.processed_batches, jammy.summary_1m, raw stream state)
\`\`\`
total_rows=2936 total_distinct=2936 total_duplicates=0
window_rows=2087 window_distinct=2087 window_duplicates=0
batches=2936 summary_events=2936000 double_applied_events=0
stream_msgs=2936 stream_duplicates=0
accepted_missing=0
unknown_batches=0
repeated_loadgen_ids=0
fault non202=81 non202_stored=46 non202_stored_events=46000
phase=warmup non202=0 non202_stored=0 first_ms=- last_ms=- first_after_apply_s=- last_after_apply_s=-
phase=before_apply non202=0 non202_stored=0 first_ms=- last_ms=- first_after_apply_s=- last_after_apply_s=-
phase=window non202=81 non202_stored=46 first_ms=1796510892527 last_ms=1796510956282 first_after_apply_s=0.3 last_after_apply_s=64.1
phase=after_window non202=0 non202_stored=0 first_ms=- last_ms=- first_after_apply_s=- last_after_apply_s=-
\`\`\`
## Replica catch-up (ms after start returned; leader view; 5 s poll)
\`\`\`
quarantine-raw-a1 all_current_after_ms=14644 leader=nats
quarantine-raw-a2 all_current_after_ms=14835 leader=nats
raw-a1 all_current_after_ms=19996 leader=nats
raw-a2 all_current_after_ms=20357 leader=nats-3
\`\`\`
## Conditional limit
Conditional limit: on a hard kill (SIGKILL) of the NATS node that leads raw-a1 and serves ingest-a1, in local docker compose (3-node R3) at 10 MB/s per target, the longest 202 gap was 6.358 s on ingest-a1 and 4.34 s on ingest-a2 (target < 5 s; accepted up to about 7.5 s). Not tested: NATS JetStream raft election/heartbeat settings, client publish retry total (PUBLISH_RETRY_TOTAL, default 3s), graceful node stop, other rates, Kubernetes.

## Cleanup and result
- Containers: 0. Volumes: 0. Image rm exit: 0. Loadgen source removed: yes.
- Result: PASS
- Live changes: none

## Step commit

- `3c13ecc95300a186dc9f63acffef9df27e979ba0` — `docs(evidence): record task 10 step 3b ruling checks`

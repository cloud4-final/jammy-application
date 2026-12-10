# replayer-go

Re-sends the batches Site B buffered in `raw-b` to Site A ingest after A returns (design state S2), and checks the result. Settings and verdicts are in [contracts/ENV.md](../../contracts/ENV.md#replayer).

## Operator steps

1. Confirm Site A holds the lease and A ingest answers `202`.
2. Run the Site B replayer Job. It stops at the first lease check that fails (holder not A, epoch changed, lease expired) and exits 0 when nothing is pending.
3. Copy the Site A Parquet files that cover the outage to a local directory.
4. Run `replayer reconcile -parquet-dir DIR` with the Site B `NATS_URL` and the Site A `DATABASE_URL`.
5. Delete from `raw-b` only when reconcile exits 0. The replayer never deletes. Handle `MISSING` and `UNVERIFIED` batches by hand.

A DR declaration starts by stopping the replayer Job and confirming it has ended.

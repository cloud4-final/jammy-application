mod support;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use chrono::{DateTime, Utc};
use dispatcher::dispatch::Options;
use dispatcher::lease::{Item, Lease, State};
use support::*;
use testkit::{Database, eventually};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

type Row = (bool, i64, bool, DateTime<Utc>);

async fn stored(database: &Database) -> Row {
    let client = database.pool.get().await.unwrap();
    let sql = "SELECT holder, epoch, fenced, renewed_at FROM jammy.site_lease_state";
    let row = client.query_one(sql, &[]).await.unwrap();
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

fn clocked(clock: &ManualClock) -> Options {
    Options {
        clock: clock.clock(),
        ..options("http://127.0.0.1:1")
    }
}

fn transitions(rig: &Rig, kind: &str) -> f64 {
    let series = format!("jammy_dispatcher_leader_transitions_total{{kind=\"{kind}\"}}");
    samples(&rig.metrics).get(&series).copied().unwrap_or(0.0)
}

#[tokio::test]
async fn one_leader_holds_the_lock() {
    let database = Database::migrated().await;
    let candidates: Vec<_> = (0..8)
        .map(|index| candidate(&database.pool, &format!("holder-{index}")))
        .collect();
    let attempts = candidates.iter().map(|leader| leader.try_acquire());
    let results = futures::future::join_all(attempts).await;
    let winners: Vec<_> = results
        .into_iter()
        .enumerate()
        .filter_map(|(index, result)| Some((index, result.unwrap()?)))
        .collect();
    assert_eq!(winners.len(), 1);
    let (winner, generation) = winners[0];
    let first = &candidates[winner];
    let second = &candidates[(winner + 1) % 8];
    assert_eq!(first.try_acquire().await.unwrap(), Some(generation));
    assert!(first.ready().await && second.ready().await);
    assert!(!second.is_held().await);

    first.release(Some(generation + 1)).await;
    assert!(first.is_held().await);
    first.release(Some(generation)).await;
    assert!(!first.is_held().await);
    assert_eq!(second.try_acquire().await.unwrap(), Some(generation + 1));
    let sql = "SELECT holder FROM jammy.leader_generation";
    let holder: String = one(&database, sql, &[]).await;
    assert_eq!(holder, format!("holder-{}", (winner + 1) % 8));

    let sql = "SELECT count(pg_terminate_backend(pid)) FROM pg_locks WHERE locktype = 'advisory'";
    assert_eq!(one::<i64>(&database, sql, &[]).await, 1);
    eventually("lost connection", async || !second.is_held().await).await;
    assert_eq!(second.generation(), 0);
    assert_eq!(first.try_acquire().await.unwrap(), Some(generation + 2));
    assert!(
        second
            .execute(generation + 1, "SELECT 1", &[])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn publishes_renewals_and_fences() {
    let database = Database::migrated().await;
    let leader = leading(&database).await;
    let clock = ManualClock::new();
    let table = MemoryTable::held("aws-site-a", 4, 1);
    let rig = rig(
        &leader,
        Some(lease(&table, "aws-site-a", &clock)),
        clocked(&clock),
    );
    let dispatcher = &rig.dispatcher;
    dispatcher.renew_lease().await.unwrap();
    let active = State {
        active: true,
        epoch: 4,
    };
    assert_eq!(dispatcher.lease_state(), active);
    let renewed = stored(&database).await;
    assert_eq!((renewed.0, renewed.1, renewed.2), (true, 4, false));

    for _ in 0..4 {
        clock.advance(5);
        dispatcher.renew_lease().await.unwrap();
        assert!(dispatcher.lease_state().active);
    }
    assert_eq!(transitions(&rig, "lease_acquired"), 1.0);
    let renewed = stored(&database).await;

    table.put("aws-site-a", 5, FAR_FUTURE);
    clock.advance(5);
    dispatcher.renew_lease().await.unwrap();
    assert_eq!(dispatcher.lease_state().epoch, 5);
    assert_eq!(transitions(&rig, "lease_acquired"), 2.0);
    assert!(stored(&database).await.3 >= renewed.3);

    let renewed = stored(&database).await;
    clock.advance(11);
    assert!(!dispatcher.lease_state().active);
    dispatcher.fence_if_stale().await.unwrap();
    assert_eq!(stored(&database).await, (false, 5, true, renewed.3));
    assert_eq!(leader.generation(), 0);
    assert_eq!(transitions(&rig, "lease_fenced"), 1.0);
}

#[tokio::test]
async fn an_unpublished_renewal_stays_inactive() {
    let database = Database::migrated().await;
    for (block, unblock, fails) in [
        (
            "INSERT INTO jammy.site_lease_state VALUES ('site-a', false, 9, true, now())",
            "DELETE FROM jammy.site_lease_state",
            false,
        ),
        (
            "ALTER TABLE jammy.site_lease_state RENAME TO hidden",
            "ALTER TABLE jammy.hidden RENAME TO site_lease_state",
            true,
        ),
    ] {
        for retry_after in [1, 11] {
            reset(&database).await;
            let leader = leading(&database).await;
            let clock = ManualClock::new();
            let table = MemoryTable::held("site-a", 4, FAR_FUTURE);
            let lease = lease(&table, "site-a", &clock);
            let rig = rig(&leader, Some(lease), clocked(&clock));
            let dispatcher = &rig.dispatcher;
            database.execute(block).await;
            assert_eq!(dispatcher.renew_lease().await.is_err(), fails);
            assert!(!dispatcher.lease_state().active);
            dispatcher.fence_if_stale().await.unwrap();
            assert_ne!(leader.generation(), 0);
            database.execute(unblock).await;
            clock.advance(retry_after);
            if retry_after < 10 {
                dispatcher.renew_lease().await.unwrap();
                assert_eq!(table.0.renewals.load(Ordering::SeqCst), 1);
                assert!(dispatcher.lease_state().active);
                let row = stored(&database).await;
                assert_eq!((row.0, row.1, row.2), (true, 4, false));
            } else {
                dispatcher.fence_if_stale().await.unwrap();
                assert!(!dispatcher.lease_state().active);
                let row = stored(&database).await;
                assert_eq!((row.0, row.1, row.2), (false, 4, true));
                assert_eq!(leader.generation(), 0);
            }
            leader.release(None).await;
        }
    }
}

#[tokio::test]
async fn fences_during_a_stalled_renewal_and_recovers() {
    let database = Database::migrated().await;
    let leader = leading(&database).await;
    let clock = ManualClock::new();
    let table = MemoryTable::default();
    let rig = rig(
        &leader,
        Some(lease(&table, "site-a", &clock)),
        clocked(&clock),
    );
    let dispatcher = &rig.dispatcher;
    dispatcher.renew_lease().await.unwrap();
    assert!(dispatcher.lease_state().active);

    let gate = Arc::new(Semaphore::new(0));
    *table.0.gate.lock().unwrap() = Some(gate.clone());
    clock.advance(5);
    let reads = table.0.reads.load(Ordering::SeqCst);
    let stalled = {
        let dispatcher = dispatcher.clone();
        tokio::spawn(async move { dispatcher.renew_lease().await })
    };
    eventually("a stalled read", async || {
        table.0.reads.load(Ordering::SeqCst) > reads
    })
    .await;
    clock.advance(6);
    dispatcher.fence_if_stale().await.unwrap();
    assert_eq!(leader.generation(), 0);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let stop = CancellationToken::new();
    assert!(
        dispatcher
            .dispatch_next(deadline, &stop, &[])
            .await
            .unwrap()
            .is_none()
    );
    *table.0.gate.lock().unwrap() = None;
    gate.add_permits(1);
    stalled.await.unwrap().unwrap();
    assert!(!dispatcher.lease_state().active);

    clock.advance(1);
    assert!(leader.try_acquire().await.unwrap().is_some());
    dispatcher.renew_lease().await.unwrap();
    assert!(dispatcher.lease_state().active);
    let row = stored(&database).await;
    assert_eq!((row.0, row.1, row.2), (true, 1, false));

    table.put("site-b", 2, FAR_FUTURE);
    dispatcher.renew_lease().await.unwrap();
    assert_eq!(leader.generation(), 0);
    let row = stored(&database).await;
    assert_eq!((row.0, row.1, row.2), (false, 1, true));
    assert_eq!(transitions(&rig, "lease_lost"), 1.0);
    dispatcher.renew_lease().await.unwrap();
    assert!(!dispatcher.lease_state().active);

    *table.0.broken.lock().unwrap() = true;
    assert!(leader.try_acquire().await.unwrap().is_some());
    assert!(dispatcher.renew_lease().await.is_err());
    assert_eq!(leader.generation(), 0);
}

#[tokio::test]
async fn a_lease_never_steals() {
    let clock = ManualClock::new();
    let table = MemoryTable::default();
    let mut manual = lease_options("site-b", &clock);
    manual.auto_acquire = false;
    let standby = Lease::new(Box::new(table.clone()), manual);
    let tick = async |lease: &Lease| lease.tick(false).await.unwrap().0;
    let inactive = |epoch| State {
        active: false,
        epoch,
    };
    assert_eq!(tick(&standby).await, inactive(0));
    assert_eq!(table.item(), None);

    let primary = lease(&table, "site-a", &clock);
    assert!(tick(&primary).await.active);
    clock.advance(4);
    assert!(tick(&primary).await.active);
    assert_eq!(table.0.renewals.load(Ordering::SeqCst), 0);
    clock.advance(1);
    assert!(tick(&primary).await.active);
    assert_eq!(table.0.renewals.load(Ordering::SeqCst), 1);
    let peer = lease(&table, "site-a", &clock);
    assert_eq!(tick(&peer).await.epoch, 1);
    assert_eq!(tick(&standby).await, inactive(1));

    table.put("site-a", 1, 1);
    assert_eq!(tick(&standby).await, inactive(1));
    assert!(tick(&primary).await.active);
    assert!(table.item().unwrap().expires_at > Utc::now().timestamp());

    let taken = Item {
        holder: Some("site-b".into()),
        epoch: 2,
        expires_at: FAR_FUTURE,
    };
    clock.advance(5);
    *table.0.taken_by.lock().unwrap() = Some(taken.clone());
    assert_eq!(tick(&primary).await, inactive(1));
    assert_eq!(table.item(), Some(taken.clone()));
    assert_eq!(tick(&primary).await, inactive(2));

    let empty = MemoryTable::default();
    *empty.0.taken_by.lock().unwrap() = Some(taken.clone());
    assert_eq!(tick(&lease(&empty, "site-a", &clock)).await, inactive(0));
    assert_eq!(empty.item(), Some(taken));
}

#[tokio::test]
async fn readiness_trusts_only_a_recent_successful_tick() {
    let clock = ManualClock::new();
    for ticked in [true, false] {
        let table = MemoryTable::default();
        let lease = lease(&table, "site-a", &clock);
        if ticked {
            lease.tick(false).await.unwrap();
        } else {
            *table.0.broken.lock().unwrap() = true;
            assert!(lease.tick(false).await.is_err());
            assert!(!lease.ready().await);
        }
        let gate = Arc::new(Semaphore::new(0));
        *table.0.gate.lock().unwrap() = Some(gate.clone());
        let reads = table.0.reads.load(Ordering::SeqCst);
        let stalled = {
            let lease = lease.clone();
            tokio::spawn(async move { lease.tick(false).await.map(drop) })
        };
        eventually("a stalled read", async || {
            table.0.reads.load(Ordering::SeqCst) > reads
        })
        .await;
        assert_eq!(lease.ready().await, ticked);
        gate.add_permits(1);
        assert_eq!(stalled.await.unwrap().is_ok(), ticked);
    }
}

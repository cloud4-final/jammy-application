mod support;

use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use async_nats::jetstream::stream::{Config, RetentionPolicy};
use chrono::Utc;
use replayer::lease::LeaseLost;
use replayer::store::Receipt;
use support::{Fixture, item, later};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn fails_over_to_the_live_target_and_keeps_the_stream() {
    let fixture = Fixture::new().await;
    let old = Utc::now().timestamp_millis() - 600_000;
    fixture.publish("b1", old, false, &["e1", "e2"]).await;
    fixture.publish("b2", old, true, &["e3"]).await;
    fixture.publish("b3", old, false, &["e4"]).await;
    fixture.ingest.lock().unwrap().duplicate.insert("b3".into());
    let settings = fixture.settings(&[&fixture.down, &fixture.up]);
    let mut replayer = fixture.open(&settings).await.unwrap();
    let started = Instant::now();
    replayer.run(&CancellationToken::new()).await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(100));
    assert_eq!(fixture.posts(), ["b1", "b2", "b3"]);
    let receipts = fixture.receipts().await;
    assert_eq!(receipts.len(), 3);
    let first = &receipts[&1];
    assert_eq!(first.target, fixture.up);
    assert_eq!((first.accepted, first.events), (Some(2), 2));
    assert_eq!((first.received_at_ms, &*receipts[&2].batch_id), (old, "b2"));
    let duplicate = &receipts[&3];
    assert!(duplicate.duplicate);
    assert_eq!((duplicate.accepted, duplicate.rejected), (None, None));
    assert_eq!(fixture.messages().await, 3);
    assert_eq!(fixture.lease.reads.load(SeqCst), 7);
}

#[tokio::test]
async fn retries_while_every_target_is_down() {
    let fixture = Fixture::new().await;
    fixture.publish_now("b1", &["e1"]).await;
    let settings = fixture.settings(&[&fixture.down]);
    let mut replayer = fixture.open(&settings).await.unwrap();
    let stop = CancellationToken::new();
    let cancel = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        stop.cancel();
    };
    let (result, ()) = tokio::join!(replayer.run(&stop), cancel);
    assert!(result.is_err());
    assert!(fixture.receipts().await.is_empty());
    assert_eq!(fixture.messages().await, 1);
    fixture.raw.delete_consumer("replayer").await.unwrap();
    fixture.ingest.lock().unwrap().down = 2;
    let settings = fixture.settings(&[&fixture.up]);
    let mut replayer = fixture.open(&settings).await.unwrap();
    replayer.retry = Duration::from_millis(2500);
    replayer.run(&CancellationToken::new()).await.unwrap();
    assert_eq!(fixture.posts(), ["b1"]);
    assert_eq!(fixture.receipts().await.len(), 1);
}

#[tokio::test]
async fn aborts_when_the_lease_is_not_held() {
    let mut fixture = Fixture::new().await;
    for id in ["b1", "b2", "b3"] {
        fixture.publish_now(id, &[id]).await;
    }
    let settings = fixture.settings(&[&fixture.up]);
    let past = Utc::now().timestamp() - 1;
    for refused in [
        item("site-a", 7, past),
        item("site-b", 7, later()),
        item("site-a", 0, later()),
        Default::default(),
    ] {
        fixture.lease.item = refused;
        let error = fixture.open(&settings).await.err().unwrap();
        assert!(error.downcast_ref::<LeaseLost>().is_some(), "{error:#}");
    }
    assert!(fixture.posts().is_empty());
    for (posts, changed) in [
        (1, item("site-b", 7, later())),
        (2, item("site-a", 8, later())),
    ] {
        fixture.lease = support::Lease::new(item("site-a", 7, later()));
        fixture.lease.change = Some((3, changed));
        let mut replayer = fixture.open(&settings).await.unwrap();
        let error = replayer.run(&CancellationToken::new()).await.unwrap_err();
        assert!(error.downcast_ref::<LeaseLost>().is_some(), "{error:#}");
        assert_eq!(fixture.posts().len(), posts);
        assert_eq!(fixture.receipts().await.len(), posts);
        assert_eq!(fixture.messages().await, 3);
        fixture.raw.delete_consumer("replayer").await.unwrap();
    }
}

#[tokio::test]
async fn restart_reuses_a_stored_receipt() {
    let fixture = Fixture::new().await;
    fixture.publish_now("b1", &["e1"]).await;
    fixture.publish_now("b2", &["e2"]).await;
    let settings = fixture.settings(&[&fixture.up]);
    drop(fixture.open(&settings).await.unwrap());
    let stored = Receipt {
        seq: 1,
        batch_id: "b1".into(),
        events: 1,
        target: "earlier".into(),
        accepted: Some(1),
        ..Default::default()
    };
    let store = fixture.client.get_key_value("replay-receipts").await;
    let value = serde_json::to_vec(&stored).unwrap();
    store.unwrap().put("1", value.into()).await.unwrap();
    let mut replayer = fixture.open(&settings).await.unwrap();
    replayer.run(&CancellationToken::new()).await.unwrap();
    assert_eq!(fixture.posts(), ["b2"]);
    let receipts = fixture.receipts().await;
    assert_eq!(receipts[&1].target, "earlier");
    assert_eq!(receipts[&2].target, fixture.up);
    let info = fixture.raw.consumer_info("replayer").await.unwrap();
    assert_eq!((info.ack_floor.stream_sequence, info.num_pending), (2, 0));
}

#[tokio::test]
async fn refuses_an_interest_stream() {
    let fixture = Fixture::new().await;
    let config = Config {
        name: "raw-i".into(),
        subjects: vec!["jammy.raw.raw-i".into()],
        retention: RetentionPolicy::Interest,
        ..Default::default()
    };
    fixture.client.create_stream(config).await.unwrap();
    let mut settings = fixture.settings(&[&fixture.up]);
    settings.stream = "raw-i".into();
    let error = fixture.open(&settings).await.err().unwrap();
    assert!(error.to_string().contains("retention"), "{error:#}");
}

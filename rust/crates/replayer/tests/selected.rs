mod support;

use std::time::Duration;

use async_nats::jetstream;
use async_nats::jetstream::kv;
use replayer::lease::LeaseLost;
use replayer::selection;
use serde_json::{Value, json};
use support::Fixture;
use testkit::{Container, eventually};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn sends_only_selected_batches_once() {
    let fixture = Fixture::new().await;
    for id in ["before", "first", "between", "remaining", "after"] {
        fixture.publish_now(id, &[id]).await;
    }
    for (seq, posts) in [
        (2, &["first"][..]),
        (2, &["first"]),
        (4, &["first", "remaining"]),
    ] {
        let settings = fixture.selected(vec![fixture.select(seq).await]);
        let mut replayer = fixture.open(&settings).await.unwrap();
        replayer.run(&CancellationToken::new()).await.unwrap();
        assert_eq!(fixture.posts(), posts);
    }
    let state = fixture.raw.get_info().await.unwrap().state;
    assert_eq!((state.messages, state.consumer_count), (5, 0));
}

#[tokio::test]
async fn stops_before_any_post_when_a_source_differs() {
    let fixture = Fixture::new().await;
    fixture.publish_now("first", &["e1"]).await;
    fixture.publish_now("later", &["e2"]).await;
    let mut wrong = fixture.select(2).await;
    wrong.sha256 = "0".repeat(64);
    let settings = fixture.selected(vec![fixture.select(1).await, wrong]);
    let mut replayer = fixture.open(&settings).await.unwrap();
    assert!(replayer.run(&CancellationToken::new()).await.is_err());
    assert!(fixture.posts().is_empty());
}

#[tokio::test]
async fn rejects_a_wrong_epoch_and_a_partial_accept() {
    let fixture = Fixture::new().await;
    fixture.publish_now("first", &["e1"]).await;
    fixture.publish_now("later", &["e2"]).await;
    let mut settings = fixture.selected(vec![fixture.select(1).await, fixture.select(2).await]);
    settings.selection.as_mut().unwrap().epoch = 6;
    let error = fixture.open(&settings).await.err().unwrap();
    assert!(error.downcast_ref::<LeaseLost>().is_some(), "{error:#}");
    settings.selection.as_mut().unwrap().epoch = 7;
    let reject = |fixture: &Fixture| {
        let mut ingest = fixture.ingest.lock().unwrap();
        ingest.reject.insert("first".into(), 1);
    };
    reject(&fixture);
    let mut replayer = fixture.open(&settings).await.unwrap();
    assert!(replayer.run(&CancellationToken::new()).await.is_err());
    assert_eq!(fixture.posts(), ["first"]);
    let store = fixture.client.get_key_value(&settings.bucket).await;
    assert!(store.unwrap().get("1").await.unwrap().is_none());
}

#[test]
fn reads_only_valid_plans() {
    let digest = "ab".repeat(32);
    let batch =
        |seq: u64, id: &str| json!({"seq": seq, "batch_id": id, "sha256": digest, "events": 1});
    let plan = |batches: Value| json!({"stream": "raw-b", "batches": batches}).to_string();
    let read = |text: &str| selection::read(text.as_bytes(), "raw-b");
    let valid = plan(json!([batch(1, "a"), batch(3, "b")]));
    assert_eq!(read(&valid).unwrap().len(), 2);
    let mut upper = batch(1, "a");
    upper["sha256"] = json!(digest.to_uppercase());
    let mut extra = batch(1, "a");
    extra["note"] = json!("x");
    for refused in [
        plan(json!([])),
        plan(json!([batch(2, "a"), batch(1, "b")])),
        plan(json!([batch(1, "a"), batch(2, "a")])),
        plan(json!([batch(0, "a")])),
        plan(json!([upper])),
        plan(json!([extra])),
        valid.replace("raw-b", "raw-c"),
        format!("{valid} {{}}"),
        format!("{valid}{}", " ".repeat(1 << 20)),
    ] {
        assert!(read(&refused).is_err(), "{refused:.200}");
    }
}

const BUCKET: &str = "replay-receipts-b2-1216-selected";

fn broker_config() -> String {
    let api = "$JS.API";
    let stream = format!("KV_{BUCKET}");
    let mut allowed = vec![
        format!("{api}.STREAM.INFO.raw-b"),
        format!("{api}.STREAM.MSG.GET.raw-b"),
        format!("{api}.DIRECT.GET.raw-b"),
        format!("{api}.STREAM.INFO.{stream}"),
    ];
    for seq in 191..=199 {
        let key = format!("$KV.{BUCKET}.{seq}");
        allowed.push(format!("{api}.DIRECT.GET.{stream}.{key}"));
        allowed.push(key);
    }
    let allowed = json!(allowed);
    format!(
        r#"jetstream {{ domain: jammy-b, store_dir: /data }}
authorization {{ users: [
  {{user: admin, password: admin}},
  {{user: selected, password: selected, permissions: {{publish: {{allow: {allowed}}}, subscribe: {{allow: ["_INBOX.>"]}}}}}}
] }}
"#
    )
}

#[tokio::test]
async fn works_with_scoped_nats_permissions() {
    let directory = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let path = directory.path().join("nats.conf");
    std::fs::write(&path, broker_config()).unwrap();
    let mount = format!("{}:/nats.conf:ro", path.display());
    let broker = Container::run(&[
        "-p",
        "127.0.0.1::4222",
        "-v",
        &mount,
        "nats:2.15.3",
        "-c",
        "/nats.conf",
    ]);
    let address = broker.address("4222");
    let open = async |account: &str| {
        let options = async_nats::ConnectOptions::new()
            .user_and_password(account.into(), account.into())
            .retry_on_initial_connect()
            .request_timeout(Some(Duration::from_secs(1)));
        jetstream::with_domain(options.connect(&address).await.unwrap(), "jammy-b")
    };
    let (admin, worker) = (open("admin").await, open("selected").await);
    eventually("JetStream", async || admin.query_account().await.is_ok()).await;
    for bucket in [BUCKET, "outside-replay"] {
        let config = kv::Config {
            bucket: bucket.into(),
            ..Default::default()
        };
        admin.create_key_value(config).await.unwrap();
    }
    let fixture = Fixture::with(broker, address.clone(), admin.clone(), 190).await;
    for id in ["before", "selected", "after"] {
        fixture.publish_now(id, &[id]).await;
    }
    let mut settings = fixture.selected(vec![fixture.select(191).await]);
    settings.bucket = BUCKET.into();
    for _ in 0..2 {
        let mut replayer = fixture.open_with(&worker, &settings).await.unwrap();
        replayer.run(&CancellationToken::new()).await.unwrap();
    }
    assert_eq!(fixture.posts(), ["selected"]);
    let publish = worker.publish("jammy.raw.raw-b", "x".into()).await.unwrap();
    assert!(publish.await.is_err());
    assert!(worker.get_key_value("outside-replay").await.is_err());
    let raw = worker.get_stream("raw-b").await.unwrap();
    assert!(raw.delete_message(191).await.is_err());
    let consumer = jetstream::consumer::pull::Config::default();
    assert!(raw.create_consumer(consumer).await.is_err());
    let store = worker.get_key_value(BUCKET).await.unwrap();
    assert!(store.create("190", "x".into()).await.is_err());
    assert!(store.get("191").await.unwrap().is_some());
    assert_eq!(fixture.messages().await, 3);
}

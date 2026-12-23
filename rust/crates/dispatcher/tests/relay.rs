mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_nats::jetstream::stream::{Config, DiscardPolicy};
use async_nats::jetstream::{self, Context};
use dispatcher::relay::{Relay, Settings};
use jammy_common::obs::Metrics;
use serde_json::{Value, json};
use support::*;
use testkit::{Container, Database, eventually};

async fn broker() -> (Container, Context) {
    let container = Container::run(&["-p", "127.0.0.1::4222", "nats:2.15.3", "-js"]);
    let url = format!("nats://{}", container.address("4222"));
    let mut client = None;
    eventually("nats", async || {
        client = async_nats::connect(&url).await.ok();
        client.is_some()
    })
    .await;
    let jetstream = jetstream::new(client.unwrap());
    eventually("jetstream", async || {
        jetstream.query_account().await.is_ok()
    })
    .await;
    (container, jetstream)
}

fn settings(stream: &str) -> Settings {
    Settings {
        stream: stream.to_owned(),
        max_age: Duration::from_secs(3600),
        max_bytes: 1 << 20,
        replicas: 1,
    }
}

fn relay(
    database: &Database,
    jetstream: &Context,
    stream: &str,
    active: impl Fn() -> bool + Send + Sync + 'static,
) -> (Relay, Metrics) {
    let metrics = Metrics::new("dispatcher", "test", "site-a").unwrap();
    let pool = database.pool.clone();
    let settings = settings(stream);
    let active = Box::new(active);
    let relay = Relay::new(pool, jetstream.clone(), settings, active, &metrics).unwrap();
    (relay, metrics)
}

async fn add(database: &Database, count: usize) {
    database
        .execute(&format!(
            "INSERT INTO jammy.control_events
                (event_type, site_id, instruction_id, generation, epoch, data)
             SELECT 'command.result', 'site-a', 'instruction-' || i, 2, 3, '{{\"status\":\"acked\"}}'
             FROM generate_series(0, {count} - 1) AS i ORDER BY i"
        ))
        .await;
}

async fn unpublished(database: &Database) -> i64 {
    let sql = "SELECT count(*) FROM jammy.control_events WHERE published_at IS NULL";
    one(database, sql, &[]).await
}

const PUBLISHED: &str = "jammy_dispatcher_control_events_total{result=\"published\"}";
const BACKLOG: &str = "jammy_dispatcher_control_events_backlog";

#[tokio::test]
async fn publishes_in_order_without_duplicates() {
    let database = Database::migrated().await;
    let (_broker, jetstream) = broker().await;
    let (mut relay, metrics) = relay(&database, &jetstream, "control-a", || true);
    relay.ensure_stream().await.unwrap();
    relay.ensure_stream().await.unwrap();
    add(&database, 3).await;
    assert!(!relay.publish_once().await.unwrap());
    assert_eq!(unpublished(&database).await, 0);
    assert_eq!(samples(&metrics)[PUBLISHED], 3.0);
    assert_eq!(samples(&metrics)[BACKLOG], 3.0);
    let stream = jetstream.get_stream("control-a").await.unwrap();
    let config = &stream.cached_info().config;
    assert_eq!(config.subjects, ["jammy.control.control-a.>"]);
    assert_eq!(config.discard, DiscardPolicy::New);
    assert_eq!(config.duplicate_window, Duration::from_secs(120));
    assert_eq!(stream.cached_info().state.messages, 3);
    let message = stream.get_raw_message(1).await.unwrap();
    assert_eq!(
        message.subject.as_str(),
        "jammy.control.control-a.command.result"
    );
    let mut envelope: Value = serde_json::from_slice(&message.payload).unwrap();
    let headers: BTreeMap<_, _> = message
        .headers
        .iter()
        .map(|(name, values)| (name.to_string(), values[0].to_string()))
        .collect();
    let id = envelope["event_id"].as_str().unwrap().to_owned();
    let expected = [
        ("Content-Type", "application/json"),
        ("Jammy-Event-Type", "command.result"),
        ("Nats-Expected-Stream", "control-a"),
        ("Nats-Msg-Id", &id),
    ];
    let expected = expected.map(|(name, value)| (name.to_owned(), value.to_owned()));
    assert_eq!(headers, BTreeMap::from(expected));
    let fields = envelope.as_object_mut().unwrap();
    assert!(fields.remove("seq").unwrap().as_i64().unwrap() > 0);
    fields.remove("event_id").unwrap();
    let at = fields.remove("occurred_at").unwrap();
    assert!(at.as_str().unwrap().ends_with('Z'));
    assert_eq!(
        envelope,
        json!({
            "schema_version": 1, "event_type": "command.result", "site_id": "site-a",
            "instruction_id": "instruction-0", "generation": 2, "epoch": 3,
            "data": {"status": "acked"},
        })
    );

    database
        .execute("UPDATE jammy.control_events SET published_at = NULL")
        .await;
    relay.publish_once().await.unwrap();
    let mut stream = jetstream.get_stream("control-a").await.unwrap();
    assert_eq!(stream.info().await.unwrap().state.messages, 3);

    add(&database, 100).await;
    assert!(relay.publish_once().await.unwrap());
    assert!(!relay.publish_once().await.unwrap());

    database.execute("TRUNCATE jammy.control_events").await;
    let cases = include_str!("../../../../contracts/testdata/control_event_cases.json");
    let cases: Vec<Value> = serde_json::from_str(cases).unwrap();
    assert_eq!(cases.len(), 5);
    let before = stream.info().await.unwrap().state.last_sequence;
    for case in &cases {
        let client = database.pool.get().await.unwrap();
        let text = |name: &str| case[name].as_str();
        let number = |name: &str| case[name].as_i64();
        let sql = "INSERT INTO jammy.control_events
            (event_type, site_id, instruction_id, generation, epoch, data)
            VALUES ($1, $2, $3, $4, $5, $6)";
        client
            .execute(
                sql,
                &[
                    &text("event_type"),
                    &text("site_id"),
                    &text("instruction_id"),
                    &number("generation"),
                    &number("epoch"),
                    &case["data"],
                ],
            )
            .await
            .unwrap();
    }
    relay.publish_once().await.unwrap();
    for (index, case) in cases.iter().enumerate() {
        let sequence = before + 1 + index as u64;
        let message = stream.get_raw_message(sequence).await.unwrap();
        let mut envelope: Value = serde_json::from_slice(&message.payload).unwrap();
        for name in ["event_id", "seq", "occurred_at"] {
            envelope[name] = case[name].clone();
        }
        assert_eq!(&envelope, case);
    }
}

#[tokio::test]
async fn marks_only_what_was_published() {
    let database = Database::migrated().await;
    let (broker, jetstream) = broker().await;
    add(&database, 3).await;
    let (mut idle, metrics) = relay(&database, &jetstream, "control-a", || false);
    idle.ensure_stream().await.unwrap();
    assert!(!idle.publish_once().await.unwrap());
    assert_eq!(unpublished(&database).await, 3);
    assert_eq!(samples(&metrics)[BACKLOG], 3.0);

    let checks = Arc::new(AtomicUsize::new(0));
    let (mut losing, _) = relay(&database, &jetstream, "control-a", move || {
        checks.fetch_add(1, Ordering::SeqCst) < 2
    });
    assert!(!losing.publish_once().await.unwrap());
    assert_eq!(unpublished(&database).await, 2);

    let (mut relay, _) = relay(&database, &jetstream, "control-a", || true);
    database
        .execute(
            "INSERT INTO jammy.control_events (event_type, site_id, instruction_id, data, published_at)
             VALUES ('command.result', 'site-a', 'old', '{}', now() - interval '8 days'),
                ('command.result', 'site-a', 'recent', '{}', now() - interval '6 days')",
        )
        .await;
    broker.stop();
    let writer = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        tokio::time::timeout(
            Duration::from_secs(1),
            database.execute("UPDATE jammy.control_events SET data = '{\"n\": 1}'"),
        )
        .await
        .unwrap();
    };
    let (result, ()) = tokio::join!(relay.publish_once(), writer);
    assert!(result.is_err());
    assert_eq!(unpublished(&database).await, 2);
    let sql = "SELECT json_agg(instruction_id ORDER BY seq) FROM jammy.control_events";
    assert_eq!(
        one::<Value>(&database, sql, &[]).await,
        json!(["instruction-0", "instruction-1", "instruction-2", "recent"])
    );
}

#[tokio::test]
async fn never_modifies_an_existing_stream() {
    let database = Database::migrated().await;
    let (_broker, jetstream) = broker().await;
    let existing = |name: &str, subject: &str| Config {
        name: name.to_owned(),
        subjects: vec![subject.to_owned()],
        max_age: Duration::from_secs(7200),
        max_bytes: 2 << 20,
        discard: DiscardPolicy::Old,
        ..Default::default()
    };
    let config = existing("control-a", "jammy.control.control-a.>");
    jetstream.create_stream(config).await.unwrap();
    let (kept, _) = relay(&database, &jetstream, "control-a", || true);
    kept.ensure_stream().await.unwrap();
    let stream = jetstream.get_stream("control-a").await.unwrap();
    let config = &stream.cached_info().config;
    assert_eq!(config.max_age, Duration::from_secs(7200));
    assert_eq!(config.max_bytes, 2 << 20);
    assert_eq!(config.discard, DiscardPolicy::Old);

    let config = existing("other", "other.subject");
    jetstream.create_stream(config).await.unwrap();
    let (mismatched, _) = relay(&database, &jetstream, "other", || true);
    assert!(mismatched.ensure_stream().await.is_err());
}

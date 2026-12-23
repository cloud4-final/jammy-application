mod support;

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::Utc;
use dispatcher::dispatch::Options;
use dispatcher::drain::{Drain, Message, Queue};
use jammy_common::hmacauth::{Auth, Headers, sign};
use serde_json::{Value, json};
use support::*;
use testkit::Database;

#[derive(Clone, Default)]
struct FakeQueue(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    messages: VecDeque<Message>,
    asked: Vec<String>,
    deleted: Vec<String>,
    released: Vec<Vec<String>>,
    down: bool,
    on_receive: Option<Box<dyn FnOnce() + Send>>,
}

#[async_trait]
impl Queue for FakeQueue {
    async fn receive(&self, attributes: &[&str]) -> Result<Vec<Message>> {
        let mut state = self.0.lock().unwrap();
        state.asked = attributes.iter().map(|name| (*name).to_owned()).collect();
        if state.down {
            bail!("queue is down");
        }
        if let Some(action) = state.on_receive.take() {
            action();
        }
        Ok(state.messages.drain(..).collect())
    }

    async fn delete(&self, receipt: &str) -> Result<()> {
        self.0.lock().unwrap().deleted.push(receipt.to_owned());
        Ok(())
    }

    async fn release(&self, receipts: &[&str]) -> Result<()> {
        let receipts = receipts.iter().map(|receipt| (*receipt).to_owned());
        self.0.lock().unwrap().released.push(receipts.collect());
        bail!("release failures are ignored")
    }

    async fn check(&self) -> Result<()> {
        if self.0.lock().unwrap().down {
            bail!("queue is down");
        }
        Ok(())
    }
}

fn auth() -> Auth {
    Auth::new(HashMap::from([("router".into(), b"secret".to_vec())]), 300)
}

fn payload(id: &str, until: &str) -> Value {
    json!({
        "instruction_id": id, "target_reduction_kw": "25.000",
        "valid_from": "2026-11-23T01:00:00Z", "valid_until": until,
    })
}

const PAST: &str = "2026-11-23T02:00:00Z";
const FUTURE: &str = "2099-11-23T02:00:00Z";

fn signed(body: &str, receipt: &str, secret: &[u8], age: i64) -> Message {
    let timestamp = Utc::now().timestamp() - age;
    let signature = sign(
        secret,
        timestamp,
        "POST",
        "/v1/instructions",
        body.as_bytes(),
    );
    Message {
        id: format!("id-{receipt}"),
        receipt: receipt.to_owned(),
        body: body.to_owned(),
        attributes: HashMap::from([
            ("X-Jammy-Key-Id".into(), "router".into()),
            ("X-Jammy-Timestamp".into(), timestamp.to_string()),
            ("X-Jammy-Signature".into(), signature),
        ]),
    }
}

fn message(body: &Value, receipt: &str) -> Message {
    signed(&body.to_string(), receipt, b"secret", 0)
}

struct Fixture {
    queue: FakeQueue,
    drain: Drain,
    rig: Rig,
}

async fn fixture(database: &Database, events: bool, auth: Auth) -> Fixture {
    reset(database).await;
    let rig = rig(
        &leading(database).await,
        None,
        options("http://127.0.0.1:1"),
    );
    let queue = FakeQueue::default();
    let drain = Drain::new(
        Box::new(queue.clone()),
        rig.leader.clone(),
        rig.dispatcher.clone(),
        auth,
        events,
        &rig.metrics,
    )
    .unwrap();
    Fixture { queue, drain, rig }
}

impl Fixture {
    async fn drain(&self, messages: Vec<Message>) -> bool {
        {
            let mut state = self.queue.0.lock().unwrap();
            state.messages = messages.into();
            state.deleted.clear();
            state.released.clear();
        }
        self.drain.drain_once().await
    }

    fn deleted(&self) -> Vec<String> {
        self.queue.0.lock().unwrap().deleted.clone()
    }

    fn released(&self) -> Vec<Vec<String>> {
        self.queue.0.lock().unwrap().released.clone()
    }

    fn results(&self) -> Vec<(String, u64)> {
        let mut results: Vec<_> = samples(&self.rig.metrics)
            .into_iter()
            .filter_map(|(series, value)| {
                let name = series.strip_prefix("jammy_dispatcher_sqs_total{result=\"")?;
                Some((name.trim_end_matches("\"}").to_owned(), value as u64))
            })
            .collect();
        results.sort();
        results
    }

    fn counted(&self) -> Vec<(String, u64)> {
        let mut results = self.results();
        results.retain(|(_, count)| *count > 0);
        results
    }
}

fn counts(expected: &[(&str, u64)]) -> Vec<(String, u64)> {
    let expected = expected.iter();
    expected
        .map(|(name, count)| ((*name).to_owned(), *count))
        .collect()
}

#[tokio::test]
async fn stores_before_deleting() {
    let database = Database::migrated().await;
    let fixture = fixture(&database, false, auth()).await;
    assert_eq!(fixture.results().len(), 6);
    let body = payload("queued", PAST);
    let mut conflicting = body.clone();
    conflicting["target_reduction_kw"] = json!("1.000");
    let mut nul_key = payload("nul", FUTURE);
    nul_key["routing_keys"] = json!(["solar\u{0}-1"]);
    let messages = vec![
        message(&body, "r1"),
        message(&body, "r2"),
        message(&conflicting, "r3"),
        message(&json!({}), "r4"),
        message(&payload("bad\u{0}id", FUTURE), "r5"),
        message(&nul_key, "r6"),
    ];
    assert!(fixture.drain(messages).await);
    assert_eq!(fixture.deleted(), ["r1", "r2"]);
    assert_eq!(
        fixture.counted(),
        counts(&[
            ("conflict", 1),
            ("duplicate", 1),
            ("inserted", 1),
            ("invalid", 3)
        ])
    );
    let sql = "SELECT json_build_array(convert_from(body, 'UTF8'), source, status,
        target_reduction_kw::text) FROM jammy.instructions";
    let stored: Value = one(&database, sql, &[]).await;
    assert_eq!(
        stored,
        json!([body.to_string(), "sqs", "expired", "25.000"])
    );
    assert_eq!(
        fixture.queue.0.lock().unwrap().asked,
        [
            "valid_until",
            "X-Jammy-Key-Id",
            "X-Jammy-Timestamp",
            "X-Jammy-Signature"
        ]
    );
}

#[tokio::test]
async fn verifies_signatures_and_router_expiry() {
    let database = Database::migrated().await;
    let fixture = fixture(&database, false, auth()).await;
    let body = payload("signed", FUTURE).to_string();
    let mut tampered = signed(&body, "tampered", b"secret", 0);
    tampered.body = payload("other", FUTURE).to_string();
    let mut unknown = signed(&body, "unknown", b"secret", 0);
    unknown
        .attributes
        .insert("X-Jammy-Key-Id".into(), "other".into());
    let mut missing = signed(&body, "missing", b"secret", 0);
    missing.attributes.remove("X-Jammy-Signature");
    let messages = vec![
        tampered,
        unknown,
        missing,
        signed(&body, "wrong-key", b"other", 0),
        signed(&body, "too-old", b"secret", 1300),
        signed(&body, "from-the-future", b"secret", -600),
    ];
    assert!(fixture.drain(messages).await);
    assert!(fixture.deleted().is_empty());
    assert_eq!(fixture.counted(), counts(&[("invalid", 6)]));

    let routed = |receipt: &str, offset: i64| {
        let mut message = signed(&body, receipt, b"secret", 600);
        let until = (Utc::now().timestamp() + offset).to_string();
        message.attributes.insert("valid_until".into(), until);
        message
    };
    let mut unreadable = routed("unreadable", 0);
    unreadable
        .attributes
        .insert("valid_until".into(), "soon".into());
    assert!(
        fixture
            .drain(vec![
                routed("expired", -1),
                routed("valid", 900),
                unreadable
            ])
            .await
    );
    assert_eq!(fixture.deleted(), ["expired", "valid", "unreadable"]);
    assert_eq!(
        fixture.counted(),
        counts(&[
            ("duplicate", 1),
            ("expired", 1),
            ("inserted", 1),
            ("invalid", 6)
        ])
    );
    fixture.rig.leader.release(None).await;

    let headers = Headers {
        key_id: "Kid".into(),
        timestamp: "Ts".into(),
        signature: "Sig".into(),
    };
    let fixture = support_custom(&database, auth().with_headers(headers)).await;
    let mut custom = signed(&body, "custom", b"secret", 0);
    custom.attributes = custom
        .attributes
        .into_iter()
        .map(|(name, value)| {
            let name = match name.as_str() {
                "X-Jammy-Key-Id" => "Kid",
                "X-Jammy-Timestamp" => "Ts",
                _ => "Sig",
            };
            (name.to_owned(), value)
        })
        .collect();
    assert!(fixture.drain(vec![custom]).await);
    assert_eq!(fixture.deleted(), ["custom"]);
}

async fn support_custom(database: &Database, auth: Auth) -> Fixture {
    fixture(database, false, auth).await
}

#[tokio::test]
async fn releases_what_it_cannot_store() {
    let database = Database::migrated().await;
    let fixture = fixture(&database, false, auth()).await;
    let batch = |count: usize| -> Vec<_> {
        (0..count)
            .map(|index| {
                message(
                    &payload(&format!("i-{index}"), FUTURE),
                    &format!("r{index}"),
                )
            })
            .collect()
    };
    database
        .execute("ALTER TABLE jammy.instructions RENAME TO hidden")
        .await;
    assert!(!fixture.drain(batch(12)).await);
    database
        .execute("ALTER TABLE jammy.hidden RENAME TO instructions")
        .await;
    assert!(fixture.deleted().is_empty());
    let sizes: Vec<_> = fixture.released().iter().map(Vec::len).collect();
    assert_eq!(sizes, [10, 2]);
    assert_eq!(fixture.counted(), counts(&[("error", 1)]));

    fixture.queue.0.lock().unwrap().down = true;
    assert!(!fixture.drain(vec![]).await);
    assert!(!fixture.drain.ready().await);
    fixture.queue.0.lock().unwrap().down = false;
    assert!(fixture.drain.ready().await);
    assert_eq!(fixture.counted(), counts(&[("error", 2)]));
    fixture.rig.leader.release(None).await;
    assert!(fixture.drain(batch(1)).await);
    assert_eq!(fixture.queue.0.lock().unwrap().messages.len(), 1);
}

#[tokio::test]
async fn releases_messages_when_the_lease_goes_stale() {
    let database = Database::migrated().await;
    reset(&database).await;
    let clock = ManualClock::new();
    let table = MemoryTable::default();
    let options = Options {
        clock: clock.clock(),
        ..options("http://127.0.0.1:1")
    };
    let leader = leading(&database).await;
    let rig = rig(&leader, Some(lease(&table, "site-a", &clock)), options);
    let queue = FakeQueue::default();
    let drain = Drain::new(
        Box::new(queue.clone()),
        leader,
        rig.dispatcher.clone(),
        auth(),
        false,
        &rig.metrics,
    )
    .unwrap();
    queue.0.lock().unwrap().messages = [message(&payload("i-1", FUTURE), "r1")].into();
    assert!(drain.drain_once().await);
    assert_eq!(queue.0.lock().unwrap().messages.len(), 1);
    rig.dispatcher.renew_lease().await.unwrap();
    let stale = clock.clone();
    queue.0.lock().unwrap().on_receive = Some(Box::new(move || stale.advance(11)));
    assert!(drain.drain_once().await);
    {
        let state = queue.0.lock().unwrap();
        assert!(state.deleted.is_empty());
        assert_eq!(state.released, [["r1"]]);
    }
    let sql = "SELECT count(*) FROM jammy.instructions";
    assert_eq!(one::<i64>(&database, sql, &[]).await, 0);
}

#[tokio::test]
async fn records_events_once() {
    let database = Database::migrated().await;
    for enabled in [true, false] {
        let fixture = fixture(&database, enabled, auth()).await;
        let mut body = payload("queued", FUTURE);
        body["routing_keys"] = json!(["solar-1", "solar-2"]);
        for receipt in ["r1", "r2"] {
            assert!(fixture.drain(vec![message(&body, receipt)]).await);
        }
        database
            .execute("UPDATE jammy.instructions SET valid_until = now()")
            .await;
        for receipt in ["r3", "r4"] {
            assert!(fixture.drain(vec![message(&body, receipt)]).await);
        }
        assert_eq!(status(&database, "queued").await, "expired");
        assert_eq!(
            fixture.counted(),
            counts(&[("duplicate", 3), ("inserted", 1)])
        );
        let mut seen = events(&database, "").await;
        if enabled {
            let digest = seen[0][5].as_object_mut().unwrap().remove("body_sha256");
            assert_eq!(digest.unwrap().as_str().unwrap().len(), 64);
            assert_eq!(
                seen,
                [
                    json!(["instruction.received", "site-a", "queued", null, null, {
                        "status": "accepted", "source": "sqs", "target_reduction_kw": "25.000",
                        "valid_from": "2026-11-23T01:00:00.000Z",
                        "valid_until": "2099-11-23T02:00:00.000Z",
                        "routing_keys": ["solar-1", "solar-2"],
                    }]),
                    json!(["instruction.status", "site-a", "queued", null, null,
                        {"previous_status": "accepted", "status": "expired"}]),
                ]
            );
        } else {
            assert!(seen.is_empty());
        }
        fixture.rig.leader.release(None).await;
    }
}

#[tokio::test]
async fn the_loop_backs_off_after_errors() {
    let database = Database::migrated().await;
    let fixture = fixture(&database, false, auth()).await;
    fixture.queue.0.lock().unwrap().down = true;
    let run = fixture.drain.run(Duration::from_millis(10));
    let _ = tokio::time::timeout(Duration::from_millis(1500), run).await;
    assert_eq!(fixture.counted(), counts(&[("error", 2)]));
}

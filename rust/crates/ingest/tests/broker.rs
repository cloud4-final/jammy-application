mod support;

use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use async_nats::Client;
use async_nats::jetstream;
use async_nats::jetstream::consumer::{AckPolicy, pull};
use async_nats::jetstream::message::StreamMessage;
use async_nats::jetstream::stream::{Config as StreamConfig, DiscardPolicy, RetentionPolicy};
use futures::StreamExt;
use ingest::server::{Backend, Intake};
use ingest::sinkjs::{Options, Sink};
use jammy_common::obs::{Metrics, nats_header};
use jammy_common::pb;
use prost::Message;
use support::*;

#[derive(Clone)]
struct Broker {
    client: Client,
    js: jetstream::Context,
    url: String,
}

fn options(stream: &str) -> Options {
    Options {
        stream: stream.into(),
        max_age: Duration::from_secs(45 * 60),
        max_bytes: 4 << 20,
        replicas: 1,
        retention: RetentionPolicy::Limits,
        discard: DiscardPolicy::New,
        quarantine_age: Duration::from_secs(168 * 3600),
        quarantine_bytes: 16 << 20,
        quarantine_replicas: 1,
        publish_retry_total: Duration::from_secs(3),
    }
}

impl Broker {
    fn sink(&self, options: &Options) -> (Arc<Sink>, Metrics) {
        let metrics = metrics();
        (
            Arc::new(Sink::new(self.client.clone(), options, &metrics).unwrap()),
            metrics,
        )
    }

    async fn intake(&self, options: &Options) -> (Intake, Metrics) {
        let (sink, metrics) = self.sink(options);
        sink.prepare().await.unwrap();
        (intake(sink, &metrics), metrics)
    }

    async fn stored(&self, stream: &str) -> StreamMessage {
        self.js
            .get_stream(stream)
            .await
            .unwrap()
            .get_raw_message(1)
            .await
            .unwrap()
    }

    async fn count(&self, stream: &str) -> u64 {
        self.js
            .get_stream(stream)
            .await
            .unwrap()
            .cached_info()
            .state
            .messages
    }

    async fn fill(&self, subject: &str) {
        for size in [64 << 10, 1 << 10, 1] {
            while self
                .js
                .publish(subject.to_owned(), vec![0; size].into())
                .await
                .unwrap()
                .await
                .is_ok()
            {}
        }
    }
}

fn failures(metrics: &Metrics) -> bool {
    metrics.render().unwrap().lines().any(|line| {
        line.starts_with("jammy_ingest_quarantine_failures_total")
            && line.contains("bad_event_id")
            && line.ends_with(" 1")
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broker_contract() {
    let (_container, address) = Container::run("4222", &["nats:2.15.3", "-js"]);
    let url = format!("nats://{address}");
    let mut client = None;
    eventually("NATS", async || {
        client = async_nats::connect(&url).await.ok();
        client.is_some()
    })
    .await;
    let client = client.unwrap();
    let broker = Broker {
        js: jetstream::new(client.clone()),
        client,
        url,
    };
    eventually("JetStream", async || {
        broker.js.query_account().await.is_ok()
    })
    .await;
    tokio::join!(
        messages(broker.clone()),
        duplicates(broker.clone()),
        raw_full(broker.clone()),
        quarantine_full(broker.clone()),
        many_rejected(broker.clone()),
        oversize(broker.clone()),
        retries_until_stream_exists(broker.clone()),
        lost_ack_is_not_a_duplicate(broker.clone()),
        prepare_keeps_existing(broker.clone()),
        interest(broker.clone()),
        binary_drains(broker.clone()),
    );
}

async fn messages(broker: Broker) {
    let (open, _) = broker.intake(&options("msg-a")).await;
    let before = chrono::Utc::now().timestamp_millis();
    let sent = batch("batch-1", vec![event("event-1")]);
    let (status, receipt) = send(&open, &sent).await;
    assert_eq!(
        (status, &receipt["accepted"], &receipt["duplicate"]),
        (202, &1.into(), &false.into())
    );
    let raw = broker.stored("msg-a").await;
    let header = |name: &str| {
        nats_header(&raw.headers, name)
            .unwrap_or_default()
            .to_owned()
    };
    assert_eq!(raw.subject.as_str(), "jammy.raw.msg-a");
    assert_eq!(raw.payload.as_ref(), sent.encode_to_vec());
    for (name, want) in [
        ("Nats-Msg-Id", "batch-1"),
        ("Jammy-Ingest-Id", "ingress-1"),
        ("Content-Type", PROTOBUF),
        ("Content-Encoding", ""),
    ] {
        assert_eq!(header(name), want, "{name}");
    }
    let names: Vec<String> = raw
        .headers
        .iter()
        .map(|(name, _)| name.to_string())
        .collect();
    for name in [
        "Nats-Msg-Id",
        "Jammy-Ingest-Id",
        "Jammy-Received-At-Ms",
        "Content-Type",
    ] {
        assert!(
            names.iter().any(|n| n == name),
            "{name} missing in {names:?}"
        );
    }
    assert!(header("Jammy-Received-At-Ms").parse::<i64>().unwrap() >= before);

    let (open, _) = broker.intake(&options("msg-b")).await;
    let body = zstd::bulk::compress(&sent.encode_to_vec(), 3).unwrap();
    assert_eq!(post(&open, body.clone(), "zstd").await.0, 202);
    let raw = broker.stored("msg-b").await;
    assert_eq!(
        (
            raw.payload.as_ref(),
            nats_header(&raw.headers, "Content-Encoding")
        ),
        (&body[..], Some("zstd"))
    );

    let (open, _) = broker.intake(&options("msg-c")).await;
    let mixed = batch("batch-1", vec![event("event-1"), bad("invalid id")]);
    let (_, receipt) = send(&open, &mixed).await;
    assert_eq!(receipt["reasons"], serde_json::json!({"bad_event_id": 1}));
    let raw = broker.stored("msg-c").await;
    let decoded = zstd::stream::decode_all(&raw.payload[..]).unwrap();
    let decoded = pb::EventBatch::decode(&decoded[..]).unwrap();
    assert_eq!(decoded, batch("batch-1", mixed.events[..1].to_vec()));
    let rejected = broker.stored("quarantine-msg-c").await;
    assert_eq!(
        pb::Event::decode(rejected.payload.clone()).unwrap(),
        mixed.events[1]
    );
    for (name, want) in [
        ("Nats-Msg-Id", "batch-1:q:1"),
        ("Jammy-Batch-Id", "batch-1"),
        ("Jammy-Reason", "bad_event_id"),
        ("Jammy-Ingest-Id", "ingress-1"),
        (
            "Jammy-Received-At-Ms",
            nats_header(&raw.headers, "Jammy-Received-At-Ms").unwrap(),
        ),
    ] {
        assert_eq!(nats_header(&rejected.headers, name), Some(want), "{name}");
    }
}

async fn duplicates(broker: Broker) {
    for (stream, event, stored) in [
        ("dup-a", event("event-1"), "dup-a"),
        ("dup-b", bad(""), "quarantine-dup-b"),
    ] {
        let (open, _) = broker.intake(&options(stream)).await;
        let batch = batch("batch-1", vec![event]);
        assert_eq!(send(&open, &batch).await.1["duplicate"], false);
        let (_, second) = send(&open, &batch).await;
        assert_eq!(
            second,
            serde_json::json!({"batch_id": "batch-1", "accepted": 0, "rejected": 0, "reasons": {}, "duplicate": true})
        );
        assert_eq!(broker.count(stored).await, 1);
    }
}

async fn raw_full(broker: Broker) {
    let (open, _) = broker
        .intake(&Options {
            max_bytes: 1 << 20,
            ..options("full-a")
        })
        .await;
    broker.fill("jammy.raw.full-a").await;
    assert_eq!(
        send(
            &open,
            &batch("batch-1", vec![event("event-1"), bad("invalid id")])
        )
        .await
        .0,
        503
    );
    assert_eq!(broker.count("quarantine-full-a").await, 0);
}

async fn quarantine_full(broker: Broker) {
    let small = Options {
        quarantine_bytes: 1024,
        ..options("qfull-a")
    };
    let (open, metrics) = broker.intake(&small).await;
    broker.fill("jammy.quarantine.qfull-a").await;
    let (status, receipt) = send(
        &open,
        &batch("batch-1", vec![event("event-1"), bad("invalid id")]),
    )
    .await;
    assert_eq!((status, &receipt["accepted"]), (202, &1.into()));
    assert_eq!(broker.count("qfull-a").await, 1);
    assert!(failures(&metrics));
    let (status, problem) = send(&open, &batch("batch-2", vec![bad("invalid id")])).await;
    assert_eq!(
        (status, problem["type"].as_str().unwrap()),
        (503, "https://jammy.dev/problems/unavailable")
    );
}

async fn many_rejected(broker: Broker) {
    let (open, _) = broker.intake(&options("many-a")).await;
    let events = (0..5000)
        .map(|index| bad(&format!("bad id {index}")))
        .collect();
    let (status, receipt) = send(&open, &batch("batch-large", events)).await;
    assert_eq!((status, &receipt["rejected"]), (202, &5000.into()));
    assert_eq!(broker.count("quarantine-many-a").await, 5000);
}

async fn oversize(broker: Broker) {
    let (open, _) = broker.intake(&options("big-a")).await;
    let events: Vec<_> = (0..10_000)
        .map(|index| {
            let mut event = event(&format!("event-{index}"));
            event.attrs = [("k".repeat(64), "x".repeat(64))].into();
            event
        })
        .collect();
    let batch = batch("batch-1", events);
    assert!(batch.encoded_len() > 1 << 20);
    let (status, problem) = send(&open, &batch).await;
    assert_eq!(
        (status, problem["detail"].as_str().unwrap()),
        (
            413,
            "Batch exceeds the storage max payload; split it into smaller batches"
        )
    );
}

async fn retries_until_stream_exists(broker: Broker) {
    let (sink, metrics) = broker.sink(&options("late-a"));
    let open = intake(sink.clone(), &metrics);
    let creating = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(600)).await;
        sink.prepare().await.unwrap();
    });
    let (status, receipt) = send(&open, &batch("batch-1", vec![event("event-1")])).await;
    creating.await.unwrap();
    assert_eq!(
        (status, &receipt["accepted"], &receipt["duplicate"]),
        (202, &1.into(), &false.into())
    );
    assert!(metrics.render().unwrap().lines().any(|line| {
        line.starts_with("jammy_ingest_publish_retries_total")
            && line.contains("no_responders")
            && !line.ends_with(" 0")
    }));
}

async fn lost_ack_is_not_a_duplicate(broker: Broker) {
    let mut requests = broker.client.subscribe("jammy.raw.lost-a").await.unwrap();
    broker.client.flush().await.unwrap();
    let client = broker.client.clone();
    let responder = tokio::spawn(async move {
        requests.next().await.unwrap();
        let second = requests.next().await.unwrap();
        let ack = r#"{"stream":"lost-a","seq":1,"duplicate":true}"#;
        client
            .publish(second.reply.unwrap(), ack.into())
            .await
            .unwrap();
    });
    let (sink, metrics) = broker.sink(&options("lost-a"));
    let (status, receipt) = send(
        &intake(sink, &metrics),
        &batch("batch-1", vec![event("event-1")]),
    )
    .await;
    responder.await.unwrap();
    assert_eq!(
        (status, &receipt["accepted"], &receipt["duplicate"]),
        (202, &1.into(), &false.into())
    );

    let _silent = broker.client.subscribe("jammy.raw.lost-b").await.unwrap();
    broker.client.flush().await.unwrap();
    let (sink, metrics) = broker.sink(&options("lost-b"));
    let started = std::time::Instant::now();
    assert_eq!(
        send(
            &intake(sink, &metrics),
            &batch("batch-1", vec![event("event-1")])
        )
        .await
        .0,
        503
    );
    assert!(started.elapsed() < Duration::from_secs(4));
    assert!(metrics.render().unwrap().lines().any(|line| {
        line.starts_with("jammy_ingest_publish_unconfirmed_total") && line.ends_with(" 1")
    }));
}

async fn prepare_keeps_existing(broker: Broker) {
    let existing = StreamConfig {
        name: "keep-a".into(),
        subjects: vec!["jammy.raw.keep-a".into()],
        max_bytes: 2 << 20,
        max_age: Duration::from_secs(600),
        duplicate_window: Duration::from_secs(300),
        ..Default::default()
    };
    broker.js.create_stream(existing.clone()).await.unwrap();
    let (sink, _) = broker.sink(&options("keep-a"));
    sink.prepare().await.unwrap();
    sink.prepare().await.unwrap();
    let kept = broker
        .js
        .get_stream("keep-a")
        .await
        .unwrap()
        .cached_info()
        .config
        .clone();
    assert_eq!(
        (
            kept.max_bytes,
            kept.max_age,
            kept.duplicate_window,
            kept.discard
        ),
        (
            existing.max_bytes,
            existing.max_age,
            existing.duplicate_window,
            DiscardPolicy::Old
        )
    );
    let created = broker
        .js
        .get_stream("quarantine-keep-a")
        .await
        .unwrap()
        .cached_info()
        .config
        .clone();
    assert_eq!(
        (
            created.max_bytes,
            created.duplicate_window,
            created.discard,
            created.num_replicas
        ),
        (16 << 20, Duration::from_secs(120), DiscardPolicy::New, 1)
    );

    let other = StreamConfig {
        name: "other-a".into(),
        subjects: vec!["other.subject".into()],
        ..Default::default()
    };
    broker.js.create_stream(other).await.unwrap();
    let error = broker
        .sink(&options("other-a"))
        .0
        .prepare()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("other-a") && error.contains("subject"),
        "{error}"
    );
}

async fn interest(broker: Broker) {
    let options = Options {
        retention: RetentionPolicy::Interest,
        discard: DiscardPolicy::Old,
        ..options("int-a")
    };
    let (sink, _) = broker.sink(&options);
    let failure = async || sink.prepare().await.unwrap_err().to_string();
    assert!(failure().await.contains("provision"));
    assert!(broker.js.get_stream("int-a").await.is_err());
    let config = StreamConfig {
        name: "int-a".into(),
        subjects: vec!["jammy.raw.int-a".into()],
        retention: RetentionPolicy::Interest,
        ..Default::default()
    };
    let stream = broker.js.create_stream(config).await.unwrap();
    assert!(failure().await.contains("archiver"));
    let add = async |name: &str, ack_policy| {
        let config = pull::Config {
            durable_name: Some(name.into()),
            filter_subject: "jammy.raw.int-a".into(),
            ack_policy,
            ..Default::default()
        };
        stream.create_consumer(config).await.unwrap();
    };
    add("archiver", AckPolicy::Explicit).await;
    assert!(failure().await.contains("processor"));
    add("processor", AckPolicy::All).await;
    assert!(failure().await.contains("explicit ACK"));
    stream.delete_consumer("processor").await.unwrap();
    add("processor", AckPolicy::Explicit).await;
    sink.prepare().await.unwrap();
    assert!(sink.check().await);
    stream.delete_consumer("processor").await.unwrap();
    assert!(!sink.check().await);
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn binary_drains(broker: Broker) {
    let (http_port, admin_port) = (free_port(), free_port());
    let process = tokio::process::Command::new(env!("CARGO_BIN_EXE_ingest"))
        .env_clear()
        .envs([
            ("SITE_ID", "test"),
            ("INSTANCE_ID", "ingress-1"),
            ("INGEST_STREAM", "bin-a"),
            ("PIPELINE_MODE", "jetstream"),
            ("NATS_URL", &broker.url),
            ("HTTP_PORT", &http_port.to_string()),
            ("ADMIN_PORT", &admin_port.to_string()),
            ("INGEST_MAX_INFLIGHT", "1"),
            ("JS_MAX_BYTES", "4MiB"),
            ("QUARANTINE_MAX_AGE", "6h"),
            ("QUARANTINE_MAX_BYTES", "2MiB"),
        ])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let http = reqwest::Client::new();
    let ready = format!("http://127.0.0.1:{admin_port}/readyz");
    let status = async |want: u16| {
        http.get(&ready)
            .send()
            .await
            .is_ok_and(|r| r.status() == want)
    };
    eventually("ready", async || status(200).await).await;
    let limits = broker
        .js
        .get_stream("quarantine-bin-a")
        .await
        .unwrap()
        .cached_info()
        .config
        .clone();
    assert_eq!(
        (limits.max_age, limits.max_bytes),
        (Duration::from_secs(6 * 3600), 2 << 20)
    );

    let uri = format!("http://127.0.0.1:{http_port}/v1/batches");
    let body = batch("batch-1", vec![event("event-1")]).encode_to_vec();
    let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Vec<u8>, std::io::Error>>(1);
    let stream =
        futures::stream::unfold(
            receiver,
            |mut r| async move { r.recv().await.map(|v| (v, r)) },
        );
    let upload = http
        .post(&uri)
        .header("content-type", PROTOBUF)
        .body(reqwest::Body::wrap_stream(stream));
    let upload = tokio::spawn(upload.send());
    sender.send(Ok(body[..1].to_vec())).await.unwrap();
    let metrics = format!("http://127.0.0.1:{admin_port}/metrics");
    eventually("upload admitted", async || {
        let text = http
            .get(&metrics)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        text.lines()
            .any(|line| line.starts_with("jammy_ingest_inflight_requests{") && line.ends_with(" 1"))
    })
    .await;
    eventually("slot in use", async || {
        http.post(&uri)
            .send()
            .await
            .is_ok_and(|r| r.status() == 429)
    })
    .await;
    let pid = process.id().unwrap().to_string();
    assert!(
        std::process::Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    eventually("draining", async || status(503).await).await;
    sender.send(Ok(body[1..].to_vec())).await.unwrap();
    drop(sender);
    assert_eq!(upload.await.unwrap().unwrap().status(), 202);
    let output = tokio::time::timeout(Duration::from_secs(20), process.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    let logs = String::from_utf8(output.stdout).unwrap();
    assert!(output.status.success(), "{logs}");
    assert_eq!(broker.stored("bin-a").await.payload.as_ref(), body);
    let started = logs
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|line| line["msg"] == "ingest started")
        .unwrap();
    assert_eq!(
        (
            &started["stream"],
            &started["js_retention"],
            &started["site"],
            &started["level"]
        ),
        (
            &"bin-a".into(),
            &"limits".into(),
            &"test".into(),
            &"INFO".into()
        )
    );
    assert!(!logs.contains("nats://"), "{logs}");
}

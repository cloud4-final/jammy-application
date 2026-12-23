#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use async_nats::jetstream::stream::{Config, DiscardPolicy, RetentionPolicy, Stream};
use async_nats::{HeaderMap, jetstream};
use async_trait::async_trait;
use aws_sdk_dynamodb::types::AttributeValue;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use futures::TryStreamExt;
use jammy_common::codec::decode_batch;
use jammy_common::config::Common;
use jammy_common::hmacauth::{Auth, REPLAY_RECEIVED_AT_HEADER, replay_headers};
use jammy_common::obs::Metrics;
use jammy_common::pb::{Event, EventBatch};
use prost::Message;
use replayer::lease::{Item, Table};
use replayer::replay::{MAX_DECODED, Replayer};
use replayer::selection::Selected;
use replayer::settings::{Plan, Settings};
use replayer::store::Receipt;
use sha2::{Digest, Sha256};
use testkit::{Container, eventually};

pub const SECRET: &str = "replay-secret";

pub fn item(holder: &str, epoch: i64, expires_at: i64) -> Item {
    let number = |value: i64| AttributeValue::N(value.to_string());
    HashMap::from([
        ("holder".to_owned(), AttributeValue::S(holder.to_owned())),
        ("epoch".to_owned(), number(epoch)),
        ("expires_at".to_owned(), number(expires_at)),
    ])
}

pub fn later() -> i64 {
    Utc::now().timestamp() + 3600
}

#[derive(Clone)]
pub struct Lease {
    pub reads: Arc<AtomicUsize>,
    pub item: Item,
    pub change: Option<(usize, Item)>,
}

impl Lease {
    pub fn new(item: Item) -> Self {
        Self {
            reads: Arc::default(),
            item,
            change: None,
        }
    }
}

#[async_trait]
impl Table for Lease {
    async fn read(&self) -> Result<Option<Item>> {
        let read = self.reads.fetch_add(1, SeqCst) + 1;
        match &self.change {
            Some((from, item)) if read >= *from => Ok(Some(item.clone())),
            _ => Ok(Some(self.item.clone())),
        }
    }
}

#[derive(Default)]
pub struct Behavior {
    pub posts: Vec<String>,
    pub reject: HashMap<String, usize>,
    pub duplicate: HashSet<String>,
    pub down: usize,
}

type Shared = Arc<Mutex<Behavior>>;

async fn ingest(
    State(state): State<Shared>,
    uri: Uri,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> Response {
    let keys = HashMap::from([("replay".to_owned(), SECRET.as_bytes().to_vec())]);
    let auth = Auth::new(keys, 300).with_headers(replay_headers());
    let text = |name: &str| {
        let value = headers.get(name).and_then(|value| value.to_str().ok());
        value.unwrap_or_default()
    };
    let received = text(REPLAY_RECEIVED_AT_HEADER).parse().unwrap_or(0);
    let signed = auth.validate_headers(&headers);
    if !signed.is_ok_and(|signed| signed.verify_replay("POST", uri.path(), &body, received)) {
        return (StatusCode::UNAUTHORIZED, "bad replay auth").into_response();
    }
    let (kind, encoding) = (
        text(header::CONTENT_TYPE.as_str()),
        text(header::CONTENT_ENCODING.as_str()),
    );
    let (batch, _) = decode_batch(body, kind, encoding, MAX_DECODED, MAX_DECODED).unwrap();
    let mut state = state.lock().unwrap();
    if state.down > 0 {
        state.down -= 1;
        return (StatusCode::SERVICE_UNAVAILABLE, "unavailable").into_response();
    }
    let id = batch.batch_id;
    state.posts.push(id.clone());
    let rejected = state.reject.get(&id).copied().unwrap_or(0);
    let answer = serde_json::json!({
        "batch_id": id,
        "accepted": batch.events.len() - rejected,
        "rejected": rejected,
        "duplicate": state.duplicate.contains(&id),
    });
    (StatusCode::ACCEPTED, answer.to_string()).into_response()
}

pub struct Fixture {
    pub url: String,
    pub client: jetstream::Context,
    pub raw: Stream,
    pub lease: Lease,
    pub ingest: Shared,
    pub up: String,
    pub down: String,
    _broker: Container,
}

pub async fn client(address: &str) -> jetstream::Context {
    let options = async_nats::ConnectOptions::new().retry_on_initial_connect();
    jetstream::new(options.connect(address).await.unwrap())
}

impl Fixture {
    pub async fn new() -> Self {
        let broker = Container::run(&["-p", "127.0.0.1::4222", "nats:2.15.3", "-js"]);
        let url = broker.address("4222");
        let client = client(&url).await;
        eventually("JetStream", async || client.query_account().await.is_ok()).await;
        Self::with(broker, url, client, 1).await
    }

    pub async fn with(
        broker: Container,
        url: String,
        client: jetstream::Context,
        first: u64,
    ) -> Self {
        let raw = client
            .create_stream(Config {
                name: "raw-b".into(),
                subjects: vec!["jammy.raw.raw-b".into()],
                retention: RetentionPolicy::Limits,
                discard: DiscardPolicy::New,
                max_bytes: 64 << 20,
                allow_direct: true,
                first_sequence: (first > 1).then_some(first),
                ..Default::default()
            })
            .await
            .unwrap();
        let state = Shared::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up = format!("http://{}", listener.local_addr().unwrap());
        let router = Router::new().fallback(ingest).with_state(state.clone());
        tokio::spawn(async move { axum::serve(listener, router).await });
        let unused = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let down = format!("http://{}", unused.local_addr().unwrap());
        Self {
            url,
            client,
            raw,
            lease: Lease::new(item("site-a", 7, later())),
            ingest: state,
            up,
            down,
            _broker: broker,
        }
    }

    pub async fn publish(&self, id: &str, received_at_ms: i64, compressed: bool, events: &[&str]) {
        let event = |id: &&str| Event {
            event_id: (*id).to_owned(),
            routing_key: "asset".into(),
            profile: "synth-small".into(),
            schema_version: 1,
            event_time_unix_ms: received_at_ms,
            ..Default::default()
        };
        let batch = EventBatch {
            batch_id: id.to_owned(),
            producer_id: "plant".into(),
            events: events.iter().map(event).collect(),
        };
        let mut data = batch.encode_to_vec();
        let mut headers = HeaderMap::new();
        headers.insert("Nats-Msg-Id", id);
        headers.insert("Content-Type", "application/x-protobuf");
        headers.insert("Jammy-Ingest-Id", "ingest-b");
        headers.insert("Jammy-Received-At-Ms", &*received_at_ms.to_string());
        if compressed {
            data = zstd::encode_all(&*data, 3).unwrap();
            headers.insert("Content-Encoding", "zstd");
        }
        let publish = self
            .client
            .publish_with_headers("jammy.raw.raw-b", headers, data.into());
        publish.await.unwrap().await.unwrap();
    }

    pub async fn publish_now(&self, id: &str, events: &[&str]) {
        self.publish(id, Utc::now().timestamp_millis(), false, events)
            .await;
    }

    pub fn settings(&self, targets: &[&str]) -> Settings {
        Settings {
            common: Common {
                site_id: "site-b".into(),
                instance_id: "test".into(),
                http_port: 1,
                admin_port: 1,
                log_level: "info".into(),
                shutdown_timeout: Duration::from_secs(5),
                pipeline_mode: "jetstream".into(),
            },
            stream: "raw-b".into(),
            bucket: "replay-receipts".into(),
            consumer: "replayer".into(),
            holder: "site-a".into(),
            table: "lease".into(),
            key: ("lease_id".into(), "db-primary".into()),
            dynamo_endpoint: String::new(),
            targets: targets.iter().map(|target| (*target).to_owned()).collect(),
            selection: None,
            interval: Duration::from_millis(20),
            secret: SECRET.into(),
        }
    }

    pub fn selected(&self, batches: Vec<Selected>) -> Settings {
        Settings {
            bucket: "replay-receipts-selected-test".into(),
            selection: Some(Plan {
                epoch: 7,
                batches,
                domain: String::new(),
            }),
            ..self.settings(&[&self.up])
        }
    }

    pub async fn select(&self, seq: u64) -> Selected {
        let message = self.raw.get_raw_message(seq).await.unwrap();
        let id = message.headers.get("Nats-Msg-Id").unwrap();
        Selected {
            seq,
            batch_id: id.to_string(),
            sha256: hex::encode(Sha256::digest(&message.payload)),
            events: 1,
        }
    }

    pub async fn open(&self, settings: &Settings) -> Result<Replayer> {
        self.open_with(&self.client, settings).await
    }

    pub async fn open_with(
        &self,
        client: &jetstream::Context,
        settings: &Settings,
    ) -> Result<Replayer> {
        let metrics = Metrics::new("replayer", "test", "site-b")?;
        let lease = Box::new(self.lease.clone());
        let mut replayer = Replayer::new(client, settings, lease, &metrics).await?;
        replayer.retry = Duration::from_millis(50);
        Ok(replayer)
    }

    pub fn posts(&self) -> Vec<String> {
        self.ingest.lock().unwrap().posts.clone()
    }

    pub async fn receipts(&self) -> HashMap<u64, Receipt> {
        let store = self.client.get_key_value("replay-receipts").await.unwrap();
        let keys: Vec<_> = store.keys().await.unwrap().try_collect().await.unwrap();
        let mut receipts = HashMap::new();
        for key in keys {
            let value = store.get(&key).await.unwrap().unwrap();
            let receipt: Receipt = serde_json::from_slice(&value).unwrap();
            receipts.insert(key.parse().unwrap(), receipt);
        }
        receipts
    }

    pub async fn messages(&self) -> u64 {
        self.raw.get_info().await.unwrap().state.messages
    }
}

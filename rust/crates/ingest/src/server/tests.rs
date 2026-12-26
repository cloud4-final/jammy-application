use super::*;
use std::collections::HashMap;
use std::sync::Mutex;

use jammy_common::hmacauth::{replay_headers, sign, sign_replay};
use prost::Message;
use tokio::sync::{Notify, mpsc};
use tower::ServiceExt;

const PROTOBUF: &str = "application/x-protobuf";
const SECRET: &[u8] = b"golden-secret";

#[derive(Clone, Copy)]
enum Fault {
    MaxPayload,
    Failed,
}

#[derive(Default)]
struct Fake {
    fault: Option<Fault>,
    block_first: bool,
    entered: Notify,
    release: Notify,
    stored: Mutex<Vec<DateTime<Utc>>>,
}

#[async_trait]
impl Backend for Fake {
    async fn prepare(&self) -> anyhow::Result<()> {
        Ok(())
    }
    async fn check(&self) -> bool {
        true
    }
    async fn store(&self, batch: &Batch) -> Result<bool, StoreError> {
        let first = {
            let mut stored = self.stored.lock().unwrap();
            stored.push(batch.received_at);
            stored.len() == 1
        };
        if self.block_first && first {
            self.entered.notify_one();
            self.release.notified().await;
        }
        match self.fault {
            Some(Fault::MaxPayload) => Err(StoreError::MaxPayload),
            Some(Fault::Failed) => Err(StoreError::Failed("down".into())),
            None => Ok(false),
        }
    }
}

fn config() -> Config {
    Config {
        instance: "ingress-1".into(),
        max_body: 16 << 20,
        max_decoded: 64 << 20,
        inflight: 2,
        inflight_bytes: 768 << 20,
        gate: gate::Config {
            max_past: Duration::from_secs(24 * 3600),
            max_future: Duration::from_secs(300),
        },
        replay: Some(
            Auth::new(
                HashMap::from([
                    ("replay".into(), SECRET.to_vec()),
                    ("other".into(), b"x".to_vec()),
                ]),
                300,
            )
            .with_headers(replay_headers()),
        ),
    }
}

fn metrics() -> Metrics {
    Metrics::new("ingest", "ingress-1", "site-a").unwrap()
}

fn intake(config: Config, backend: Arc<Fake>) -> (Intake, Metrics) {
    let metrics = metrics();
    let intake = Intake::new(config, backend, None, None, &metrics).unwrap();
    intake.set_ready(true);
    (intake, metrics)
}

fn sample_at(age: Duration) -> pb::EventBatch {
    pb::EventBatch {
        batch_id: "batch-1".into(),
        producer_id: "test".into(),
        events: vec![pb::Event {
            event_id: "event-1".into(),
            routing_key: "asset-1".into(),
            profile: "synth-small".into(),
            schema_version: 1,
            event_time_unix_ms: (Utc::now() - age).timestamp_millis(),
            ..Default::default()
        }],
    }
}

fn sample() -> Vec<u8> {
    sample_at(Duration::ZERO).encode_to_vec()
}

fn request(body: impl Into<Body>, media: &str, encoding: &str) -> Request {
    let mut builder = http::Request::post(ROUTE).header("content-type", media);
    if !encoding.is_empty() {
        builder = builder.header("content-encoding", encoding);
    }
    builder.body(body.into()).unwrap()
}

struct Reply {
    status: u16,
    headers: HeaderMap,
    body: String,
}

impl Reply {
    fn header(&self, name: &str) -> &str {
        header_text(&self.headers, name)
    }
    fn json(&self) -> serde_json::Value {
        serde_json::from_str(&self.body).unwrap()
    }
}

async fn read(response: Response) -> Reply {
    let (parts, body) = response.into_parts();
    let body = axum::body::to_bytes(body, 1 << 20).await.unwrap();
    Reply {
        status: parts.status.as_u16(),
        headers: parts.headers,
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

async fn send(intake: &Intake, request: Request) -> Reply {
    read(intake.router().oneshot(request).await.unwrap()).await
}

fn golden(name: &str, reply: &Reply) -> String {
    format!(
        "== {name}\nstatus={}\nContent-Type={}\nRetry-After={}\nbody={}\n",
        reply.status,
        reply.header("content-type"),
        reply.header("retry-after"),
        serde_json::to_string(&reply.body).unwrap()
    )
}

fn replay_request(
    body: &[u8],
    key: &str,
    timestamp: i64,
    received: &str,
    signature: &str,
) -> Request {
    let headers = replay_headers();
    let mut request = request(body.to_vec(), PROTOBUF, "");
    for (name, value) in [
        (headers.key_id.as_str(), key),
        (headers.timestamp.as_str(), &timestamp.to_string()),
        (headers.signature.as_str(), signature),
        (REPLAY_RECEIVED_AT_HEADER, received),
    ] {
        if !value.is_empty() {
            let name = http::HeaderName::from_bytes(name.as_bytes()).unwrap();
            request.headers_mut().insert(name, value.parse().unwrap());
        }
    }
    request
}

#[tokio::test]
async fn problem_bodies_match_go() {
    let want = include_str!(
        "../../../../../apps/ingest-go/internal/server/testdata/problem_bodies.golden"
    );
    let mut got = String::new();
    for (name, response) in [
        ("busy", busy()),
        ("unavailable", unavailable()),
        (
            "too_large_decoded",
            too_large("decoded body exceeds size limit"),
        ),
        (
            "too_large_request",
            too_large("request body exceeds size limit"),
        ),
        (
            "bad_request_invalid_batch",
            bad_request("invalid event batch"),
        ),
        (
            "bad_request_html_chars",
            bad_request("syntax error: unexpected token <html> & \"quote\""),
        ),
        ("bad_request_unicode", bad_request("잘못된 본문\u{2028}")),
        (
            "bad_request_interrupted",
            bad_request("Request body was interrupted"),
        ),
        (
            "bad_request_replay_header",
            bad_request("Invalid X-Jammy-Replay-Received-At-Ms"),
        ),
        (
            "unauthorized_replay_disabled",
            unauthorized("unauthorized", "Replay is not enabled"),
        ),
        (
            "unauthorized_replay_failed",
            unauthorized("stale_timestamp", "Replay authentication failed"),
        ),
        (
            "bad_signature",
            unauthorized("bad_signature", "Replay authentication failed"),
        ),
    ] {
        let reply = read(response).await;
        let text = golden(name, &reply);
        got += &text.replacen('\n', &format!("\nreturn={}\n", reply.status), 1);
    }
    let batch = sample();
    let now = Utc::now().timestamp();
    let received = (now - 3600) * 1000;
    let other = sign_replay(b"x", now, "POST", ROUTE, &batch, received);
    let cases = [
        (
            "handler_replay_unknown_key",
            16 << 20,
            None,
            replay_request(&batch, "other", now, &received.to_string(), &other),
        ),
        (
            "handler_wire_limit",
            8,
            None,
            request(batch.clone(), PROTOBUF, ""),
        ),
        (
            "handler_unsupported_content_type",
            16 << 20,
            None,
            request(batch.clone(), "text/plain", ""),
        ),
        (
            "handler_unsupported_content_encoding",
            16 << 20,
            None,
            request(batch.clone(), PROTOBUF, "gzip"),
        ),
        (
            "handler_invalid_zstd_frame",
            16 << 20,
            None,
            request("not a zstd frame", PROTOBUF, "zstd"),
        ),
        (
            "handler_invalid_event_batch",
            16 << 20,
            None,
            request("not a batch", PROTOBUF, ""),
        ),
        (
            "handler_storage_max_payload",
            16 << 20,
            Some(Fault::MaxPayload),
            request(batch.clone(), PROTOBUF, ""),
        ),
        (
            "handler_storage_unavailable",
            16 << 20,
            Some(Fault::Failed),
            request(batch.clone(), PROTOBUF, ""),
        ),
    ];
    for (name, max_body, fault, request) in cases {
        let backend = Arc::new(Fake {
            fault,
            ..Default::default()
        });
        let (intake, _) = intake(
            Config {
                max_body,
                ..config()
            },
            backend,
        );
        got += &golden(name, &send(&intake, request).await);
    }
    pretty(&got, want);
}

fn pretty(got: &str, want: &str) {
    for (got, want) in got.lines().zip(want.lines()) {
        assert_eq!(got, want);
    }
    assert_eq!(got.len(), want.len());
}

#[tokio::test]
async fn replay_uses_original_receive_time() {
    let backend = Arc::new(Fake::default());
    let (intake, _) = intake(config(), backend.clone());
    let body = sample_at(Duration::from_secs(29 * 3600 + 60)).encode_to_vec();
    let now = Utc::now().timestamp();
    let original = (now - 29 * 3600) * 1000;
    let signature = sign_replay(SECRET, now, "POST", ROUTE, &body, original);
    let reply = send(
        &intake,
        replay_request(&body, "replay", now, &original.to_string(), &signature),
    )
    .await;
    assert_eq!((reply.status, &reply.json()["accepted"]), (202, &1.into()));
    assert_eq!(
        backend.stored.lock().unwrap()[0].timestamp_millis(),
        original
    );
    let reply = send(&intake, request(body, PROTOBUF, "")).await;
    assert_eq!((reply.status, &reply.json()["rejected"]), (202, &1.into()));
}

#[tokio::test]
async fn replay_rejects_bad_auth_or_parse() {
    let body = sample();
    let now = Utc::now().timestamp();
    let original = (now - 29 * 3600) * 1000;
    let at = original.to_string();
    let good = sign_replay(SECRET, now, "POST", ROUTE, &body, original);
    let stale = sign_replay(SECRET, now - 3600, "POST", ROUTE, &body, original);
    let mut tampered = body.clone();
    tampered.push(0);
    let mut only_received = request(body.clone(), PROTOBUF, "");
    only_received
        .headers_mut()
        .insert("x-jammy-replay-received-at-ms", at.parse().unwrap());
    let cases = [
        (false, replay_request(&body, "replay", now, &at, &good), 401),
        (
            true,
            replay_request(&body, "replay", now, &(original + 1).to_string(), &good),
            401,
        ),
        (
            true,
            replay_request(
                &body,
                "replay",
                now,
                &at,
                &sign(SECRET, now, "POST", ROUTE, &body),
            ),
            401,
        ),
        (
            true,
            replay_request(&body, "replay", now - 3600, &at, &stale),
            401,
        ),
        (
            true,
            replay_request(&tampered, "replay", now, &at, &good),
            401,
        ),
        (true, replay_request(&body, "replay", now, &at, ""), 401),
        (
            true,
            replay_request(&body, "replay", now, "+12", &good),
            400,
        ),
        (true, replay_request(&body, "replay", now, "", &good), 400),
        (true, only_received, 401),
    ];
    for (index, (enabled, request, want)) in cases.into_iter().enumerate() {
        let backend = Arc::new(Fake::default());
        let mut config = config();
        if !enabled {
            config.replay = None;
        }
        let (intake, _) = intake(config, backend.clone());
        assert_eq!(send(&intake, request).await.status, want, "case {index}");
        assert!(backend.stored.lock().unwrap().is_empty(), "case {index}");
    }
}

#[tokio::test]
async fn unready_rejects_before_reading_body() {
    let (intake, _) = intake(config(), Arc::default());
    intake.set_ready(false);
    let body = Body::from_stream(futures::stream::poll_fn(
        |_| -> std::task::Poll<Option<Result<Bytes, std::io::Error>>> { panic!("body was read") },
    ));
    let reply = send(&intake, request(body, PROTOBUF, "")).await;
    assert_eq!(
        (
            reply.status,
            reply.header("retry-after"),
            reply.header("connection")
        ),
        (503, "2", "close")
    );
}

#[tokio::test]
async fn admitted_request_finishes_while_draining() {
    let (intake, _) = intake(config(), Arc::default());
    let (sender, mut receiver) = mpsc::channel::<Bytes>(1);
    let body = Body::from_stream(futures::stream::poll_fn(move |context| {
        receiver
            .poll_recv(context)
            .map(|chunk| chunk.map(Ok::<_, std::io::Error>))
    }));
    let task = tokio::spawn({
        let intake = intake.clone();
        async move { send(&intake, request(body, PROTOBUF, "")).await }
    });
    let bytes = Bytes::from(sample());
    sender.send(bytes.slice(..1)).await.unwrap();
    sender.reserve().await.unwrap();
    intake.drain();
    intake.set_ready(false);
    sender.send(bytes.slice(1..)).await.unwrap();
    drop(sender);
    let reply = task.await.unwrap();
    assert_eq!((reply.status, &reply.json()["accepted"]), (202, &1.into()));
}

#[tokio::test]
async fn inflight_limit_gauge_and_cancellation() {
    let backend = Arc::new(Fake {
        block_first: true,
        ..Default::default()
    });
    let (intake, metrics) = intake(
        Config {
            inflight: 1,
            ..config()
        },
        backend.clone(),
    );
    let has = |name: &str, value: &str| {
        let text = metrics.render().unwrap();
        let found = text
            .lines()
            .find(|line| line.starts_with(&format!("{name}{{")))
            .unwrap();
        assert!(found.ends_with(&format!(" {value}")), "{found}");
    };
    has("jammy_ingest_inflight_limit", "1");
    has("jammy_ingest_inflight_requests", "0");
    let first = tokio::spawn({
        let intake = intake.clone();
        async move { send(&intake, request(sample(), PROTOBUF, "")).await.status }
    });
    backend.entered.notified().await;
    has("jammy_ingest_inflight_requests", "1");
    let second = send(&intake, request(sample(), PROTOBUF, "")).await;
    assert_eq!((second.status, second.header("retry-after")), (429, "1"));
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    has("jammy_ingest_inflight_requests", "0");
    let text = metrics.render().unwrap();
    assert!(
        text.lines()
            .any(|l| l.starts_with("jammy_ingest_events_total")
                && l.contains(r#"result="canceled""#)
                && l.ends_with(" 1")),
        "{text}"
    );
    assert!(
        text.contains(r#"http_response_status_code="499""#),
        "{text}"
    );
    assert_eq!(
        send(&intake, request(sample(), PROTOBUF, "")).await.status,
        202
    );
}

fn sizeless_zstd(raw: &[u8]) -> Vec<u8> {
    zstd::stream::encode_all(raw, 1).unwrap()
}

#[tokio::test]
async fn byte_budget_limits_and_releases() {
    let (max_body, max_decoded) = (64 << 10, 128 << 10);
    let backend = Arc::new(Fake {
        block_first: true,
        ..Default::default()
    });
    let config = Config {
        max_body,
        max_decoded,
        inflight_bytes: REQUEST_OVERHEAD + 2 * max_body + 4 * max_decoded,
        ..config()
    };
    let (intake, _) = intake(config, backend.clone());
    let post = |intake: Intake| async move {
        send(&intake, request(sizeless_zstd(&sample()), PROTOBUF, "zstd")).await
    };
    let first = tokio::spawn(post(intake.clone()));
    backend.entered.notified().await;
    let second = post(intake.clone()).await;
    assert_eq!((second.status, second.header("retry-after")), (429, "1"));
    backend.release.notify_one();
    assert_eq!(first.await.unwrap().status, 202);
    assert_eq!(post(intake).await.status, 202);
}

#[tokio::test]
async fn byte_budget_uses_declared_zstd_size() {
    let backend = Arc::new(Fake {
        block_first: true,
        ..Default::default()
    });
    let (intake, _) = intake(
        Config {
            inflight_bytes: 289 << 20,
            ..config()
        },
        backend.clone(),
    );
    let mut batch = sample_at(Duration::ZERO);
    batch.events = vec![batch.events[0].clone(); 9];
    let body = zstd::bulk::compress(&batch.encode_to_vec(), 1).unwrap();
    let post = |intake: Intake, body: Vec<u8>| async move {
        let mut request = request(body.clone(), PROTOBUF, "zstd");
        request
            .headers_mut()
            .insert("content-length", body.len().into());
        send(&intake, request).await.status
    };
    let first = tokio::spawn(post(intake.clone(), body.clone()));
    backend.entered.notified().await;
    assert_eq!(post(intake, body).await, 202);
    backend.release.notify_one();
    assert_eq!(first.await.unwrap(), 202);
}

#[tokio::test]
async fn zstd_bomb_is_413() {
    let (intake, _) = intake(config(), Arc::default());
    let bomb = zstd::bulk::compress(&vec![0; (64 << 20) + 1], 1).unwrap();
    assert_eq!(
        send(&intake, request(bomb, PROTOBUF, "zstd")).await.status,
        413
    );
}

struct Scripted {
    prepares: std::sync::atomic::AtomicU32,
    entered: mpsc::Sender<()>,
    results: tokio::sync::Mutex<mpsc::Receiver<bool>>,
}

#[async_trait]
impl Backend for Scripted {
    async fn prepare(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.prepares.fetch_add(1, Ordering::SeqCst) > 0,
            "first prepare fails"
        );
        Ok(())
    }
    async fn check(&self) -> bool {
        self.entered.send(()).await.unwrap();
        self.results.lock().await.recv().await.unwrap_or(false)
    }
    async fn store(&self, _: &Batch) -> Result<bool, StoreError> {
        Ok(false)
    }
}

#[tokio::test(start_paused = true)]
async fn maintain_tolerates_transient_check_failure() {
    let (entered, mut entries) = mpsc::channel(1);
    let (sender, results) = mpsc::channel(1);
    let backend = Scripted {
        prepares: 0.into(),
        entered,
        results: results.into(),
    };
    let intake = Intake::new(config(), Arc::new(backend), None, None, &metrics()).unwrap();
    let stop = CancellationToken::new();
    tokio::spawn(intake.clone().maintain(stop.clone()));
    let script = [
        (true, false),
        (false, true),
        (false, true),
        (true, true),
        (false, true),
        (false, true),
        (false, true),
        (true, false),
    ];
    for (index, (result, want)) in script.into_iter().enumerate() {
        entries.recv().await.unwrap();
        assert_eq!(intake.ready(), want, "check {index}");
        sender.send(result).await.unwrap();
    }
    stop.cancel();
}

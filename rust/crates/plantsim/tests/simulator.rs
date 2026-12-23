use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, to_bytes};
use http::{Request, StatusCode};
use jammy_common::httpclient;
use jammy_common::obs::Metrics;
use plantsim::forward::{FORWARDED, Leader};
use plantsim::simulator::Simulator;
use plantsim::state::{Epochs, Store};
use serde_json::{Value, json};
use tower::ServiceExt;

#[derive(Default)]
struct Shared {
    epochs: Mutex<Epochs>,
    saves: AtomicUsize,
    down: AtomicBool,
}

#[derive(Clone, Default)]
struct Memory(Arc<Shared>);

#[async_trait]
impl Store for Memory {
    async fn load(&self) -> Result<Epochs> {
        Ok(self.0.epochs.lock().unwrap().clone())
    }

    async fn save(&self, epochs: &Epochs) -> Result<()> {
        self.0.saves.fetch_add(1, SeqCst);
        tokio::time::sleep(Duration::from_millis(20)).await;
        if self.0.down.load(SeqCst) {
            bail!("api down");
        }
        epochs.clone_into(&mut self.0.epochs.lock().unwrap());
        Ok(())
    }
}

fn metrics() -> Metrics {
    Metrics::new("plantsim", "plantsim-1", "site-a").unwrap()
}

fn simulator(delay: Duration, fail_ratio: f64) -> Simulator {
    Simulator::new(delay, fail_ratio, &metrics()).unwrap()
}

fn plain() -> Router {
    Arc::new(simulator(Duration::ZERO, 0.0)).router()
}

fn leader(identity: &str, holder: &str) -> Leader {
    Leader {
        client: httpclient::new().unwrap(),
        identity: identity.to_owned(),
        holder: Arc::new(Mutex::new(holder.to_owned())),
    }
}

fn command(asset: &str, epoch: i64) -> Value {
    json!({
        "command_id": format!("{asset}-{epoch}"),
        "instruction_id": "i1",
        "asset_id": asset,
        "reduction_kw": "12.500",
        "generation": 1,
        "epoch": epoch,
        "valid_until": "2026-11-23T03:00:00Z",
    })
}

async fn send(router: &Router, request: http::request::Builder, body: String) -> (u16, String) {
    let request = request.method("POST").uri("/v1/commands");
    let request = request.body(Body::from(body)).unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    (status.as_u16(), body)
}

async fn expect(router: &Router, asset: &str, epoch: i64, code: u16, status: &str) {
    let body = command(asset, epoch).to_string();
    let answer = send(router, Request::builder(), body).await;
    let expected = format!("{{\"status\":\"{status}\"}}\n");
    assert_eq!(answer, (code, expected), "{asset} at epoch {epoch}");
}

#[tokio::test]
async fn keeps_the_highest_epoch_and_repeats_outcomes() {
    let router = plain();
    for (asset, epoch, code, status) in [
        ("a", 0, 200, "acked"),
        ("a", 1, 200, "acked"),
        ("a", 5, 200, "acked"),
        ("a", 5, 200, "acked"),
        ("a", 4, 409, "stale_epoch"),
        ("a", 1, 200, "acked"),
        ("b", 0, 200, "acked"),
    ] {
        expect(&router, asset, epoch, code, status).await;
    }
}

#[tokio::test]
async fn failed_commands_repeat_and_do_not_advance_the_epoch() {
    let memory = Memory::default();
    let mut failing = simulator(Duration::ZERO, 1.0);
    failing.store = Some(Box::new(memory.clone()));
    let router = Arc::new(failing).router();
    expect(&router, "a", 5, 503, "error").await;
    expect(&router, "a", 5, 503, "error").await;
    assert_eq!(memory.0.saves.load(SeqCst), 0);
}

#[tokio::test]
async fn rejects_invalid_bodies() {
    let router = plain();
    let mut refused = vec![
        "{}".to_owned(),
        "x".into(),
        format!("{} {{}}", command("a", 1)),
        json!({"pad": "x".repeat(70_000)}).to_string(),
    ];
    for (field, value) in [
        ("command_id", json!("")),
        ("instruction_id", Value::Null),
        ("asset_id", json!(1)),
        ("reduction_kw", json!("")),
        ("generation", Value::Null),
        ("epoch", json!(-1)),
        ("valid_until", json!("0001-01-01T00:00:00Z")),
        ("valid_until", json!("tomorrow")),
    ] {
        let mut body = command("a", 1);
        body[field] = value;
        refused.push(body.to_string());
    }
    for body in refused {
        let answer = send(&router, Request::builder(), body.clone()).await;
        let expected = (400, "{\"status\":\"invalid_body\"}\n".to_owned());
        assert_eq!(answer, expected, "{body:.200}");
    }
    let get = Request::get("/v1/commands").body(Body::empty()).unwrap();
    let status = router.clone().oneshot(get).await.unwrap().status();
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn canceled_command_does_not_advance_the_epoch() {
    let router = Arc::new(simulator(Duration::from_millis(200), 0.0)).router();
    let canceled = expect(&router, "a", 5, 200, "acked");
    let canceled = tokio::time::timeout(Duration::from_millis(50), canceled).await;
    assert!(canceled.is_err());
    expect(&router, "a", 2, 200, "acked").await;
}

#[tokio::test]
async fn saves_before_acknowledging() {
    let memory = Memory::default();
    let mut saving = simulator(Duration::ZERO, 0.0);
    saving.store = Some(Box::new(memory.clone()));
    let router = Arc::new(saving).router();
    memory.0.down.store(true, SeqCst);
    expect(&router, "a", 3, 503, "error").await;
    memory.0.down.store(false, SeqCst);
    expect(&router, "a", 3, 200, "acked").await;
    assert_eq!(memory.0.epochs.lock().unwrap()["a"], 3);
}

#[tokio::test]
async fn one_save_covers_waiting_commands() {
    let memory = Memory::default();
    let mut saving = simulator(Duration::ZERO, 0.0);
    saving.store = Some(Box::new(memory.clone()));
    let router = Arc::new(saving).router();
    let sends: Vec<_> = (0..200)
        .map(|index| {
            let router = router.clone();
            tokio::spawn(async move {
                expect(&router, &format!("asset-{index}"), 4, 200, "acked").await;
            })
        })
        .collect();
    for send in sends {
        send.await.unwrap();
    }
    assert_eq!(memory.0.epochs.lock().unwrap().len(), 200);
    let saves = memory.0.saves.load(SeqCst);
    assert!(saves <= 3, "{saves} saves");
}

#[tokio::test]
async fn new_leader_restores_epochs() {
    let memory = Memory::default();
    memory.0.epochs.lock().unwrap().insert("a".into(), 5);
    let mut next = simulator(Duration::ZERO, 0.0);
    next.follow(Box::new(memory.clone()), leader("p2@h", "p2@h"));
    let next = Arc::new(next);
    let router = next.clone().router();
    expect(&router, "a", 6, 503, "not_leader").await;
    let leading = tokio::spawn(async move { next.lead().await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    expect(&router, "a", 4, 409, "stale_epoch").await;
    expect(&router, "a", 6, 200, "acked").await;
    assert_eq!(memory.0.epochs.lock().unwrap()["a"], 6);
    leading.abort();
    let _ = leading.await;
    expect(&router, "a", 7, 503, "not_leader").await;
}

#[tokio::test]
async fn follower_forwards_once_to_the_leader() {
    let front = plain();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = front.clone();
    tokio::spawn(async move { axum::serve(listener, service).await });
    let follower = |holder: String| {
        let mut follower = simulator(Duration::ZERO, 0.0);
        follower.follow(
            Box::new(Memory::default()),
            leader("p2@10.0.0.2:8080", &holder),
        );
        Arc::new(follower).router()
    };
    let router = follower(format!("p1@{address}"));
    expect(&router, "a", 7, 200, "acked").await;
    expect(&front, "a", 6, 409, "stale_epoch").await;
    let forwarded = Request::builder().header(FORWARDED, "1");
    let answer = send(&router, forwarded, command("a", 8).to_string()).await;
    assert_eq!(answer, (503, "{\"status\":\"not_leader\"}\n".to_owned()));
    for holder in ["", "p1", "p2@10.0.0.2:8080"] {
        expect(&follower(holder.into()), "a", 9, 503, "not_leader").await;
    }
    let gone = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = gone.local_addr().unwrap();
    drop(gone);
    let router = follower(format!("p1@{address}"));
    let answer = send(&router, Request::builder(), command("a", 9).to_string()).await;
    assert_eq!(answer.0, 502);
}

#[tokio::test]
async fn metrics_have_bounded_labels() {
    let metrics = metrics();
    let simulator = Simulator::new(Duration::ZERO, 0.0, &metrics).unwrap();
    let router = Arc::new(simulator).router();
    expect(&router, "asset-1", 5, 200, "acked").await;
    expect(&router, "asset-1", 2, 409, "stale_epoch").await;
    let text = metrics.render().unwrap();
    for expected in [
        "jammy_plantsim_commands_total",
        r#"service="plantsim""#,
        r#"site="site-a""#,
        r#"instance="plantsim-1""#,
        r#"result="acked""#,
        r#"result="stale_epoch""#,
        r#"result="error""#,
        r#"http_request_method="POST""#,
        r#"http_route="/v1/commands""#,
        r#"http_response_status_code="200""#,
        r#"http_response_status_code="409""#,
        "http_server_request_duration_seconds_bucket",
        r#"le="0.001""#,
        r#"le="10""#,
    ] {
        assert!(text.contains(expected), "{expected} is missing:\n{text}");
    }
    assert!(!text.contains("asset-1"));
}

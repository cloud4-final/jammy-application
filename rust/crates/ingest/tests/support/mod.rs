#![allow(dead_code)]

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use ingest::server::{Backend, Config, Intake};
use jammy_common::obs::Metrics;
use jammy_common::{gate, pb};
use prost::Message;
use tower::ServiceExt;

pub const PROTOBUF: &str = "application/x-protobuf";

pub fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().unwrap();
    assert!(
        output.status.success(),
        "docker {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

pub struct Container(pub String);

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", "-v", &self.0])
            .output();
    }
}

impl Container {
    pub fn run(port: &str, args: &[&str]) -> (Self, String) {
        let publish = format!("127.0.0.1::{port}");
        let container = Self(docker(&[&["run", "-d", "-p", &publish], args].concat()));
        let address = docker(&["port", &container.0, &format!("{port}/tcp")]);
        (container, address)
    }
}

pub async fn eventually<F: AsyncFnMut() -> bool>(what: &str, mut check: F) {
    for _ in 0..600 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out: {what}");
}

pub fn metrics() -> Metrics {
    Metrics::new("ingest", "ingress-1", "site-a").unwrap()
}

pub fn intake(backend: Arc<dyn Backend>, metrics: &Metrics) -> Intake {
    let config = Config {
        instance: "ingress-1".into(),
        max_body: 16 << 20,
        max_decoded: 64 << 20,
        inflight: 2,
        inflight_bytes: 768 << 20,
        gate: gate::Config {
            max_past: Duration::from_secs(24 * 3600),
            max_future: Duration::from_secs(300),
        },
        replay: None,
    };
    let intake = Intake::new(config, backend, None, metrics).unwrap();
    intake.set_ready(true);
    intake
}

pub fn event(id: &str) -> pb::Event {
    pb::Event {
        event_id: id.into(),
        routing_key: "asset-1".into(),
        profile: "synth-small".into(),
        schema_version: 1,
        event_time_unix_ms: chrono::Utc::now().timestamp_millis(),
        ..Default::default()
    }
}

pub fn bad(id: &str) -> pb::Event {
    pb::Event {
        event_id: id.into(),
        ..Default::default()
    }
}

pub fn batch(id: &str, events: Vec<pb::Event>) -> pb::EventBatch {
    pb::EventBatch {
        batch_id: id.into(),
        producer_id: "test".into(),
        events,
    }
}

pub async fn post(intake: &Intake, body: Vec<u8>, encoding: &str) -> (u16, serde_json::Value) {
    let mut request = http::Request::post("/v1/batches")
        .header("content-type", PROTOBUF)
        .header(
            "traceparent",
            "00-00000000000000000000000000000042-0000000000000023-01",
        );
    if !encoding.is_empty() {
        request = request.header("content-encoding", encoding);
    }
    let response = intake
        .router()
        .oneshot(request.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

pub async fn send(intake: &Intake, batch: &pb::EventBatch) -> (u16, serde_json::Value) {
    post(intake, batch.encode_to_vec(), "").await
}

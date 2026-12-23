mod support;

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use support::*;
use testkit::{Database, eventually};

const BASE: [(&str, &str); 4] = [
    ("SITE_ID", "site-a"),
    ("INSTANCE_ID", "one"),
    ("PLANT_GATEWAY_URL", "http://127.0.0.1:1"),
    ("LEASE_MODE", "disabled"),
];
const DYNAMO: [(&str, &str); 3] = [
    ("LEASE_MODE", "dynamodb"),
    ("LEASE_TABLE", "test"),
    ("LEASE_AUTO_ACQUIRE", "false"),
];
const EVENTS: [(&str, &str); 4] = [
    ("DB_POOL_MAX", "2"),
    ("CONTROL_EVENTS_ENABLED", "true"),
    ("CONTROL_EVENTS_STREAM", "control-a"),
    ("NATS_URL", "nats://127.0.0.1:1"),
];

fn command(settings: &[&[(&str, &str)]]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dispatcher"));
    command.env_clear();
    for group in settings {
        command.envs(group.iter().copied());
    }
    command
}

fn failure(settings: &[&[(&str, &str)]]) -> String {
    let output = command(settings).output().unwrap();
    assert_eq!(output.status.code(), Some(1), "{settings:?}");
    String::from_utf8(output.stderr).unwrap().trim().to_owned()
}

#[test]
fn rejects_invalid_settings() {
    let first = failure(&[&[("SITE_ID", "ci"), ("INSTANCE_ID", "one")]]);
    assert_eq!(first, "PLANT_GATEWAY_URL is required");
    assert_eq!(failure(&[&BASE]), "DATABASE_URL is required");
    for (name, value) in [
        ("INSTANCE_ID", ""),
        ("COMMAND_TIMEOUT_SECONDS", "0"),
        ("DISPATCH_POLL_SECONDS", "0"),
        ("COMPLIANCE_TOLERANCE", "0"),
        ("COMMAND_TIMEOUT_SECONDS", "1s"),
        ("COMPLIANCE_GRACE_SECONDS", "-1"),
        ("COMPLIANCE_TOLERANCE", "NaN"),
        ("ALLOCATION_STATE_MAX_AGE", "120"),
        ("PLANT_GATEWAY_URL", "plantsim:8080"),
        ("SQS_ENDPOINT", "localhost"),
        ("LEASE_MODE", "static"),
        ("LEASE_MODE", ""),
        ("ALLOCATION_MODE", "other"),
        ("RANKING_ABNORMAL_LOOKBACK", "15"),
    ] {
        let error = failure(&[&BASE, &[(name, value)]]);
        assert!(error.contains(name), "{name}={value}: {error}");
    }
    let error = failure(&[&BASE, &[("SQS_QUEUE_URL", "https://sqs/queue")]]);
    assert!(error.contains("HMAC"), "{error}");
    for (name, value, message) in [
        (
            "CONTROL_EVENTS_STREAM",
            "",
            "CONTROL_EVENTS_STREAM is required",
        ),
        (
            "CONTROL_EVENTS_STREAM",
            "control.a",
            "invalid CONTROL_EVENTS_STREAM",
        ),
        (
            "CONTROL_EVENTS_STREAM",
            "control a",
            "invalid CONTROL_EVENTS_STREAM",
        ),
        ("NATS_URL", "", "NATS_URL is required"),
        ("NATS_URL", "http://nats", "invalid NATS_URL"),
        ("DB_POOL_MAX", "1", "DB_POOL_MAX must be at least 2"),
        (
            "CONTROL_EVENTS_MAX_AGE",
            "0s",
            "CONTROL_EVENTS_MAX_AGE must be positive",
        ),
        (
            "CONTROL_EVENTS_MAX_BYTES",
            "0",
            "invalid CONTROL_EVENTS_MAX_BYTES",
        ),
        (
            "CONTROL_EVENTS_REPLICAS",
            "0",
            "invalid CONTROL_EVENTS_REPLICAS",
        ),
        (
            "CONTROL_EVENTS_REPLICAS",
            "6",
            "invalid CONTROL_EVENTS_REPLICAS",
        ),
        (
            "CONTROL_EVENTS_REPLICAS",
            "abc",
            "invalid CONTROL_EVENTS_REPLICAS",
        ),
        (
            "CONTROL_EVENTS_ENABLED",
            "yes",
            "CONTROL_EVENTS_ENABLED must be true or false",
        ),
    ] {
        assert_eq!(failure(&[&BASE, &EVENTS, &[(name, value)]]), message);
    }
    let minimum = "LEASE_LIVENESS_SECONDS must be at least";
    let short = [
        ("LEASE_TTL_SECONDS", "2"),
        ("LEASE_RENEW_SECONDS", "1"),
        ("LEASE_FENCE_SECONDS", "1"),
    ];
    let liveness = |value| [("LEASE_LIVENESS_SECONDS", value)];
    for (settings, message) in [
        (vec![&liveness("14")[..]], format!("{minimum} 15")),
        (vec![&short, &liveness("1")], format!("{minimum} 2")),
        (
            vec![&short, &liveness("2")],
            "DATABASE_URL is required".into(),
        ),
        (
            vec![&[("LEASE_RENEW_SECONDS", "0")]],
            "invalid LEASE_RENEW_SECONDS".into(),
        ),
        (
            vec![&[("LEASE_RENEW_SECONDS", "15")]],
            "LEASE_RENEW_SECONDS must be positive and less than LEASE_TTL_SECONDS".into(),
        ),
        (
            vec![&[("LEASE_FENCE_SECONDS", "15")]],
            "LEASE_FENCE_SECONDS must be less than LEASE_TTL_SECONDS".into(),
        ),
        (
            vec![&[("LEASE_AUTO_ACQUIRE", "")]],
            "LEASE_AUTO_ACQUIRE is required".into(),
        ),
        (
            vec![&[("LEASE_AUTO_ACQUIRE", "maybe")]],
            "invalid LEASE_AUTO_ACQUIRE".into(),
        ),
        (
            vec![&[("LEASE_TABLE", "")]],
            "LEASE_TABLE is required".into(),
        ),
        (
            vec![&[("DYNAMODB_ENDPOINT", "localhost")]],
            "invalid DYNAMODB_ENDPOINT".into(),
        ),
    ] {
        let groups = [&[&BASE[..], &DYNAMO], &settings[..]].concat();
        assert_eq!(failure(&groups), message);
    }
}

struct Service(Child, String);

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Service {
    fn start(settings: &[&[(&str, &str)]]) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port().to_string();
        drop(listener);
        let mut command = command(settings);
        command.env("ADMIN_PORT", &port).stdout(Stdio::null());
        let child = command.spawn().unwrap();
        Self(child, format!("127.0.0.1:{port}"))
    }

    async fn get(&self, path: &str) -> Option<(u16, String)> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::TcpStream::connect(&self.1).await.ok()?;
        let request = format!("GET {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.ok()?;
        let mut text = String::new();
        stream.read_to_string(&mut text).await.ok()?;
        let status = text.get(9..12)?.parse().ok()?;
        Some((status, text))
    }

    async fn status(&self, path: &str) -> u16 {
        self.get(path).await.map_or(0, |(status, _)| status)
    }

    fn terminate(&mut self) -> i32 {
        let pid = self.0.id().to_string();
        Command::new("kill").arg(&pid).status().unwrap();
        self.0.wait().unwrap().code().unwrap()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn finishes_inflight_sends_with_nats_down() {
    let database = Database::migrated().await;
    reset(&database).await;
    let gateway = Gateway::with(|_, _| (200, Duration::from_millis(1000)), 1000).await;
    let settings = [
        ("DATABASE_URL", database.url.as_str()),
        ("PLANT_GATEWAY_URL", gateway.url.as_str()),
        ("SHUTDOWN_TIMEOUT_SECONDS", "10"),
    ];
    let mut service = Service::start(&[&BASE, &EVENTS, &settings]);
    eventually("ready", async || service.status("/readyz").await == 200).await;
    assert_eq!(service.status("/livez").await, 200);
    instruct(&database, "i-1", "25.000", "{}").await;
    eventually("a send", async || gateway.count() == 1).await;
    let (_, metrics) = service.get("/metrics").await.unwrap();
    for name in [
        "is_leader",
        "lease_active",
        "leader_transitions_total",
        "compliance_total",
        "control_events_backlog",
    ] {
        assert!(
            metrics.contains(&format!("jammy_dispatcher_{name}{{")),
            "{name}"
        );
    }
    let started = Instant::now();
    assert_eq!(tokio::task::block_in_place(|| service.terminate()), 0);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(commands(&database, "i-1").await[0].1, "acked");
    let next = candidate(&database.pool, "next");
    assert!(next.try_acquire().await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn reports_a_missing_lease_table() {
    let database = Database::migrated().await;
    let settings = [
        ("DATABASE_URL", database.url.as_str()),
        ("DYNAMODB_ENDPOINT", "http://127.0.0.1:1"),
        ("AWS_REGION", "us-east-1"),
        ("AWS_ACCESS_KEY_ID", "test"),
        ("AWS_SECRET_ACCESS_KEY", "test"),
        ("DB_POOL_MAX", "1"),
    ];
    let mut service = Service::start(&[&BASE, &DYNAMO, &settings]);
    eventually("live", async || service.status("/livez").await == 200).await;
    assert_eq!(service.status("/readyz").await, 503);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(service.status("/livez").await, 200);
    assert_eq!(tokio::task::block_in_place(|| service.terminate()), 0);
}

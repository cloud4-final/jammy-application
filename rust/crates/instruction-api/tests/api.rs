#[allow(dead_code)]
mod support;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use http::Request;
use instruction_api::api::Options;
use instruction_api::repo::{Command, Detail, Receipt, Store, StoreError, Stored, Submission};
use jammy_common::hmacauth::Headers;
use serde_json::json;
use support::{Call, Client, PATH, auth, body, signed};

type Failure = fn() -> StoreError;

#[derive(Default)]
struct Fake {
    stored: Mutex<HashMap<String, Vec<u8>>>,
    epochs: Mutex<Vec<Option<i64>>>,
    seen: Mutex<Vec<String>>,
    failure: Mutex<Option<Failure>>,
    panics: AtomicBool,
}

impl Fake {
    fn fail(&self, failure: Option<Failure>) {
        *self.failure.lock().unwrap() = failure;
    }

    fn failed(&self) -> Result<(), StoreError> {
        self.failure
            .lock()
            .unwrap()
            .map_or(Ok(()), |failure| Err(failure()))
    }

    fn calls(&self) -> usize {
        self.epochs.lock().unwrap().len() + self.seen.lock().unwrap().len()
    }
}

fn receipt(id: &str) -> Receipt {
    Receipt {
        instruction_id: id.into(),
        status: "accepted".into(),
        received_at: "2026-11-23T01:00:00+00:00".into(),
    }
}

#[async_trait]
impl Store for Fake {
    async fn submit(&self, new: Submission) -> Result<Stored, StoreError> {
        self.epochs.lock().unwrap().push(new.lease_epoch);
        self.failed()?;
        let mut stored = self.stored.lock().unwrap();
        let receipt = receipt(&new.instruction.id);
        match stored.get(&new.instruction.id) {
            Some(body) if *body == new.body => Ok(Stored::Existing(receipt)),
            Some(_) => Err(StoreError::Conflict),
            None => {
                stored.insert(new.instruction.id, new.body);
                Ok(Stored::Created(receipt))
            }
        }
    }

    async fn detail(&self, id: &str) -> Result<Option<Detail>, StoreError> {
        self.seen.lock().unwrap().push(id.to_owned());
        assert!(!self.panics.load(SeqCst), "boom");
        self.failed()?;
        if id.starts_with("missing") {
            return Ok(None);
        }
        Ok(Some(Detail {
            receipt: receipt(id),
            target_reduction_kw: "12.500".into(),
            valid_from: "2026-11-23T01:00:00+00:00".into(),
            valid_until: "2026-11-23T02:00:00+00:00".into(),
            commands: vec![Command {
                command_id: "c".into(),
                asset_id: "a<b".into(),
                reduction_kw: "2.500".into(),
                status: "acked".into(),
                generation: 1,
                epoch: 0,
                sent_at: Some("2026-11-23T01:00:05.000120+00:00".into()),
                acked_at: None,
            }],
        }))
    }
}

fn fixture() -> (Arc<Fake>, Client) {
    let store = Arc::new(Fake::default());
    (store.clone(), Client::new(store))
}

fn unreadable(read: &Arc<AtomicBool>) -> Body {
    let read = read.clone();
    Body::from_stream(futures::stream::poll_fn(move |_| {
        read.store(true, SeqCst);
        std::task::Poll::Ready(Some(Err::<Bytes, _>(std::io::Error::other("cut"))))
    }))
}

#[tokio::test]
async fn problem_bodies_match_the_go_golden_file() {
    let (store, client) = fixture();
    let golden = include_str!(
        "../../../../apps/instruction-api/internal/api/testdata/problem_bodies.golden"
    );
    let mut expected = HashMap::new();
    for section in golden.split("== ").skip(1) {
        let (code, rest) = section.split_once('\n').unwrap();
        let line = rest
            .lines()
            .find_map(|line| line.strip_prefix("body="))
            .unwrap();
        expected.insert(code, serde_json::from_str::<String>(line).unwrap());
    }
    let zeros = "0".repeat(64);
    let conflicting = body(json!({}));
    client.post(&conflicting, &[]).await;
    let mut other = conflicting.clone();
    other.push(b' ');
    let call = |key, offset, signature| Call {
        key,
        offset,
        signature,
        ..Call::default()
    };
    let data = body(json!({}));
    let mut replies = vec![
        (
            "bad_signature",
            client.call(&data, call("k", 0, Some(&zeros))).await,
        ),
        (
            "stale_timestamp",
            client.call(&data, call("k", -301, None)).await,
        ),
        ("unknown_key", client.call(&data, call("x", 0, None)).await),
        (
            "payload_too_large",
            client.post(&vec![b'x'; 65537], &[]).await,
        ),
        ("conflict", client.post(&other, &[]).await),
        ("invalid_body", client.post(b"{}", &[]).await),
        ("not_found", client.get("/v1/instructions/missing").await),
        (
            "bad_request",
            client.post(&data, &[("X-Lease-Epoch", "x")]).await,
        ),
    ];
    store.fail(Some(|| StoreError::StaleEpoch));
    replies.push(("stale_epoch", client.post(&data, &[]).await));
    store.fail(Some(|| StoreError::Failed(anyhow::anyhow!("down"))));
    replies.push(("unavailable", client.post(&data, &[]).await));
    let call = Call {
        method: "GET",
        ..Call::default()
    };
    replies.push(("bad_request_405", client.call(b"", call).await));
    store.panics.store(true, SeqCst);
    replies.push(("unavailable_500", client.get("/v1/instructions/x").await));
    for (code, reply) in replies {
        assert_eq!(reply.body, expected.remove(code).unwrap(), "{code}");
    }
    assert!(expected.is_empty(), "{expected:?}");
}

#[tokio::test]
async fn rejected_requests_do_not_read_the_body() {
    let (store, client) = fixture();
    for (header, value, code) in [
        ("X-Jammy-Key-Id", "", "bad_signature"),
        ("X-Jammy-Key-Id", "unknown", "unknown_key"),
        ("X-Jammy-Timestamp", "", "bad_signature"),
        ("X-Jammy-Timestamp", "invalid", "bad_signature"),
        ("X-Jammy-Timestamp", "0", "stale_timestamp"),
        ("X-Jammy-Signature", "", "bad_signature"),
        ("Content-Length", "65537", "payload_too_large"),
    ] {
        for (method, path) in [("POST", PATH), ("GET", "/v1/instructions/x")] {
            let read = Arc::new(AtomicBool::new(false));
            let call = Call {
                method,
                path,
                ..Call::default()
            };
            let mut request = signed(b"", &call).map(|()| unreadable(&read));
            request.headers_mut().insert(
                http::HeaderName::from_bytes(header.as_bytes()).unwrap(),
                value.parse().unwrap(),
            );
            let reply = client.send(request).await;
            let status = if code == "payload_too_large" {
                413
            } else {
                401
            };
            reply.problem(status, code);
            assert_eq!(reply.headers["connection"], "close");
            assert!(!read.load(SeqCst), "{method} {header}={value}");
        }
    }
    let read = Arc::new(AtomicBool::new(false));
    let request = signed(b"", &Call::default()).map(|()| unreadable(&read));
    client.send(request).await.problem(400, "bad_request");
    assert_eq!(store.calls(), 0);
}

#[tokio::test]
async fn limits_streamed_bodies() {
    let store = Arc::new(Fake::default());
    let data = body(json!({}));
    let options = Options {
        max_body: data.len(),
        ..Options::default()
    };
    let client = Client::with(store.clone(), auth("k"), options);
    assert_eq!(client.post(&data, &[]).await.status, 202);
    let chunks = [Bytes::from(data.clone()), Bytes::from_static(b"x")];
    let stream = futures::stream::iter(chunks.map(Ok::<_, std::io::Error>));
    let request = signed(&data, &Call::default()).map(|()| Body::from_stream(stream));
    let reply = client.send(request).await;
    reply.problem(413, "payload_too_large");
    assert_eq!(store.calls(), 1);
}

#[tokio::test]
async fn validates_lease_epoch_and_idempotency_headers() {
    let (store, client) = fixture();
    let long = "k".repeat(256);
    for (name, value) in [
        ("X-Jammy-Lease-Epoch", ""),
        ("X-Jammy-Lease-Epoch", "-1"),
        ("X-Jammy-Lease-Epoch", "1.5"),
        ("X-Jammy-Lease-Epoch", "+1"),
        ("X-Jammy-Lease-Epoch", "9223372036854775808"),
        ("X-Jammy-Lease-Epoch", "12345678901234567890"),
        ("Idempotency-Key", ""),
        ("Idempotency-Key", "has space"),
        ("Idempotency-Key", &long),
        ("Idempotency-Key", "키"),
    ] {
        let reply = client.post(&body(json!({})), &[(name, value)]).await;
        reply.problem(400, "bad_request");
    }
    let twice = [("Idempotency-Key", "a"), ("Idempotency-Key", "a")];
    client
        .post(&body(json!({})), &twice)
        .await
        .problem(400, "bad_request");
    let hidden = [("X-Jammy-Lease-Epoch", ""), ("X-Lease-Epoch", "10")];
    client
        .post(&body(json!({})), &hidden)
        .await
        .problem(400, "bad_request");
    assert_eq!(store.calls(), 0);
    for headers in [
        &[("X-Jammy-Lease-Epoch", "0")][..],
        &[("X-Jammy-Lease-Epoch", "9223372036854775807")],
        &[("X-Lease-Epoch", "11")],
        &[("X-Jammy-Lease-Epoch", "12"), ("X-Lease-Epoch", "10")],
        &[],
    ] {
        assert_eq!(client.post(&body(json!({})), headers).await.status, 202);
    }
    let expected = [Some(0), Some(i64::MAX), Some(11), Some(12), None];
    assert_eq!(*store.epochs.lock().unwrap(), expected);
}

#[tokio::test]
async fn routes_methods_and_paths() {
    let (_, client) = fixture();
    let plain = |method: &str, path: &str| {
        let request = Request::builder().method(method).uri(path);
        request.body(Body::empty()).unwrap()
    };
    let health = client.send(plain("GET", "/")).await;
    assert_eq!(
        (health.status, health.body.as_str()),
        (200, r#"{"status":"ok"}"#)
    );
    for (path, allow) in [
        (PATH, "POST"),
        ("/commands", "POST"),
        ("/v1/instructions/x", "GET"),
        ("/", "GET"),
    ] {
        for method in ["PUT", "DELETE", "PATCH"] {
            let reply = client.send(plain(method, path)).await;
            reply.problem(405, "bad_request");
            assert_eq!(reply.headers["allow"], allow);
        }
    }
    client
        .send(plain("GET", "/v2/other"))
        .await
        .problem(404, "not_found");
    client.send(plain("FOO1", "/v1/instructions/x")).await;
    for path in ["/v1/instructions?debug=1", "/commands"] {
        let call = Call {
            path,
            ..Call::default()
        };
        assert_eq!(client.call(&body(json!({})), call).await.status, 202);
    }
    let text = client.metrics.render().unwrap();
    assert!(text.contains(r#"http_request_method="_OTHER""#) && !text.contains("FOO1"));
    assert!(text.contains(r#"http_route="unmatched""#) && !text.contains("/v2/other"));
}

#[tokio::test]
async fn decodes_item_ids() {
    let (store, client) = fixture();
    let ids = [
        ("control%2Fsite-a", "control/site-a"),
        ("", ""),
        ("with%20space", "with space"),
        ("%ED%95%9C%EA%B8%80", "한글"),
        ("a%252Fb", "a%2Fb"),
    ];
    for (raw, id) in ids {
        let reply = client.get(&format!("/v1/instructions/{raw}")).await;
        assert_eq!(
            (reply.status, &reply.json()["instruction_id"]),
            (200, &json!(id))
        );
    }
    assert_eq!(*store.seen.lock().unwrap(), ids.map(|(_, id)| id));
    client
        .get("/v1/instructions/bad%00id")
        .await
        .problem(404, "not_found");
    client
        .get("/v1/instructions/%ff")
        .await
        .problem(404, "not_found");
    client
        .get("/v1/instructions/%zz")
        .await
        .problem(400, "bad_request");
    assert_eq!(store.calls(), ids.len());
}

#[tokio::test]
async fn renders_details_and_survives_panics() {
    let (store, client) = fixture();
    let reply = client.get("/v1/instructions/x").await;
    assert_eq!(
        reply.body,
        concat!(
            r#"{"instruction_id":"x","status":"accepted","received_at":"2026-11-23T01:00:00+00:00","#,
            r#""target_reduction_kw":"12.500","valid_from":"2026-11-23T01:00:00+00:00","valid_until":"2026-11-23T02:00:00+00:00","#,
            r#""commands":[{"command_id":"c","asset_id":"a<b","reduction_kw":"2.500","status":"acked","generation":1,"epoch":0,"#,
            r#""sent_at":"2026-11-23T01:00:05.000120+00:00","acked_at":null}]}"#
        )
    );
    store.panics.store(true, SeqCst);
    client
        .get("/v1/instructions/x")
        .await
        .problem(500, "unavailable");
}

#[tokio::test]
async fn custom_names_replace_the_defaults() {
    let store = Arc::new(Fake::default());
    let names = Headers {
        key_id: "X-Custom-Key".into(),
        timestamp: "X-Custom-Ts".into(),
        signature: "X-Custom-Sig".into(),
    };
    let options = Options {
        epoch_headers: vec!["X-Custom-Epoch".into()],
        id_fields: vec!["command_id".into()],
        post_paths: vec!["/ingest/cmd".into()],
        ..Options::default()
    };
    let client = Client::with(store.clone(), auth("k").with_headers(names), options);
    let custom = |path: &'static str, data: Vec<u8>| {
        let call = Call {
            path,
            headers: &[("X-Custom-Epoch", "3"), ("X-Jammy-Lease-Epoch", "bad")],
            ..Call::default()
        };
        let mut request = signed(&data, &call).map(|()| Body::from(data));
        for (from, to) in [
            ("x-jammy-key-id", "x-custom-key"),
            ("x-jammy-timestamp", "x-custom-ts"),
            ("x-jammy-signature", "x-custom-sig"),
        ] {
            let value = request.headers_mut().remove(from).unwrap();
            request.headers_mut().insert(to, value);
        }
        request
    };
    let data = body(json!({"command_id": "cmd-1"}));
    let reply = client.send(custom("/ingest/cmd", data.clone())).await;
    assert_eq!(
        (reply.status, &reply.json()["instruction_id"]),
        (202, &json!("cmd-1"))
    );
    assert_eq!(*store.epochs.lock().unwrap(), [Some(3)]);
    let only_instruction = custom("/ingest/cmd", body(json!({})));
    client
        .send(only_instruction)
        .await
        .problem(422, "invalid_body");
    let default_headers = Call {
        path: "/ingest/cmd",
        ..Call::default()
    };
    client
        .call(&data, default_headers)
        .await
        .problem(401, "bad_signature");
    for path in ["/commands", PATH] {
        client
            .send(custom(path, data.clone()))
            .await
            .problem(404, "not_found");
    }
}

#[tokio::test]
async fn counts_results() {
    let (store, client) = fixture();
    let results = || {
        let text = client.metrics.render().unwrap();
        let lines = text
            .lines()
            .filter(|line| line.starts_with("jammy_instruction_requests_total{"));
        let mut results: Vec<_> = lines
            .map(|line| {
                let label = line
                    .split(r#"result=""#)
                    .nth(1)
                    .unwrap()
                    .split('"')
                    .next()
                    .unwrap();
                (
                    label.to_owned(),
                    line.rsplit(' ').next().unwrap().parse::<u64>().unwrap(),
                )
            })
            .collect();
        results.sort();
        results
    };
    assert_eq!(results().len(), 8);
    assert!(results().iter().all(|(_, count)| *count == 0));
    let data = body(json!({"instruction_id": "metric-secret-id"}));
    let mut other = data.clone();
    other.push(b' ');
    client.post(&data, &[]).await;
    client.post(&data, &[]).await;
    client.post(&other, &[]).await;
    client.post(b"{}", &[]).await;
    client.get("/v1/instructions/metric-secret-id").await;
    client.get("/v1/instructions/missing").await;
    client
        .call(
            &data,
            Call {
                key: "unknown",
                ..Call::default()
            },
        )
        .await;
    store.fail(Some(|| StoreError::Failed(anyhow::anyhow!("down"))));
    client.post(&data, &[]).await;
    store.fail(Some(|| StoreError::Fenced));
    client.post(&data, &[]).await.problem(503, "unavailable");
    let expected = [
        ("accepted", 1),
        ("conflict", 1),
        ("error", 1),
        ("existing", 2),
        ("fenced", 1),
        ("invalid", 1),
        ("not_found", 1),
        ("unauthorized", 1),
    ];
    assert_eq!(
        results(),
        expected.map(|(label, count)| (label.to_owned(), count))
    );
    let text = client.metrics.render().unwrap();
    assert!(text.contains(r#"http_route="/v1/instructions/{id}""#));
    assert!(!text.contains("metric-secret-id"));
}

#[test]
fn rejects_invalid_environment() {
    let directory = std::env::temp_dir().join(format!("instruction-api-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let file = |name: &str, content: &str| {
        let path = directory.join(name);
        std::fs::write(&path, content).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let (good, empty) = (file("good", r#"{"k":"s"}"#), file("empty", "{}"));
    let blank = file("blank", r#"{"k":""}"#);
    for (name, value, want) in [
        ("SITE_ID", "", "SITE_ID is required"),
        ("HMAC_KEYS_FILE", "", "HMAC_KEYS_FILE is required"),
        ("HMAC_KEYS_FILE", empty.as_str(), "invalid HMAC_KEYS_FILE"),
        ("HMAC_KEYS_FILE", blank.as_str(), "invalid HMAC_KEYS_FILE"),
        ("HMAC_KEYS_FILE", "/missing", "invalid HMAC_KEYS_FILE"),
        (
            "HMAC_MAX_SKEW_SECONDS",
            "0",
            "invalid HMAC_MAX_SKEW_SECONDS",
        ),
        (
            "HMAC_MAX_SKEW_SECONDS",
            "5m",
            "invalid HMAC_MAX_SKEW_SECONDS",
        ),
        (
            "INSTRUCTION_MAX_BODY_BYTES",
            "0",
            "invalid INSTRUCTION_MAX_BODY_BYTES",
        ),
        (
            "INSTRUCTION_MAX_BODY_BYTES",
            "1MB",
            "invalid INSTRUCTION_MAX_BODY_BYTES",
        ),
        (
            "INSTRUCTION_POST_PATHS",
            "/a,b",
            "invalid INSTRUCTION_POST_PATHS: entries must start with '/'",
        ),
        (
            "INSTRUCTION_POST_PATHS",
            " , ",
            "invalid INSTRUCTION_POST_PATHS: must not be empty",
        ),
        (
            "LEASE_EPOCH_HEADER",
            " ",
            "invalid LEASE_EPOCH_HEADER: must not be empty",
        ),
        (
            "INSTRUCTION_ID_FIELD",
            " ",
            "invalid INSTRUCTION_ID_FIELD: must not be empty",
        ),
        (
            "HMAC_KEY_ID_HEADER",
            " ",
            "invalid HMAC_KEY_ID_HEADER: must not be empty",
        ),
        (
            "CONTROL_EVENTS_ENABLED",
            "yes",
            "invalid CONTROL_EVENTS_ENABLED",
        ),
        ("WRITE_FENCE", "1", "invalid WRITE_FENCE"),
        ("DATABASE_URL", "", "DATABASE_URL is required"),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_instruction-api"))
            .env_clear()
            .envs([
                ("SITE_ID", "a"),
                ("INSTANCE_ID", "i"),
                ("HMAC_KEYS_FILE", &good),
            ])
            .env("DATABASE_URL", "postgres://a@127.0.0.1:1/a")
            .env(name, value)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.starts_with(want),
            "{name}={value}: {error}"
        );
    }
    std::fs::remove_dir_all(directory).unwrap();
}

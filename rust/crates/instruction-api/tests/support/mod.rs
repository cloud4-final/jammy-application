use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::Router;
use axum::body::{Body, to_bytes};
use http::Request;
use instruction_api::api::{Api, Options};
use instruction_api::repo::Store;
use jammy_common::hmacauth::{Auth, sign};
use jammy_common::obs::Metrics;
use serde_json::{Value, json};
use tower::ServiceExt;

pub const PATH: &str = "/v1/instructions";
pub const KEY: &[u8] = b"instruction-test-key";

pub fn auth(id: &str) -> Auth {
    Auth::new(HashMap::from([(id.to_owned(), KEY.to_vec())]), 300)
}

pub fn unique(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!("{prefix}-{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

pub fn body(changes: Value) -> Vec<u8> {
    let mut fields = json!({
        "instruction_id": unique("inst"), "target_reduction_kw": "12.500",
        "valid_from": "2026-11-23T01:00:00Z", "valid_until": "2026-11-23T02:00:00Z",
    });
    for (name, value) in changes.as_object().unwrap() {
        fields[name] = value.clone();
    }
    serde_json::to_vec(&fields).unwrap()
}

#[derive(Clone)]
pub struct Client {
    pub router: Router,
    pub metrics: Metrics,
}

pub struct Reply {
    pub status: u16,
    pub headers: http::HeaderMap,
    pub body: String,
}

impl Reply {
    pub fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }

    #[track_caller]
    pub fn problem(&self, status: u16, code: &str) {
        assert_eq!(self.status, status, "{}", self.body);
        assert_eq!(self.headers["content-type"], "application/problem+json");
        let document = self.json();
        assert_eq!(
            document["type"],
            format!("https://jammy.dev/problems/{code}")
        );
        assert_eq!(document["status"], status);
    }
}

pub struct Call<'a> {
    pub method: &'a str,
    pub path: &'a str,
    pub key: &'a str,
    pub offset: i64,
    pub signature: Option<&'a str>,
    pub headers: &'a [(&'a str, &'a str)],
}

impl Default for Call<'_> {
    fn default() -> Self {
        Self {
            method: "POST",
            path: PATH,
            key: "k",
            offset: 0,
            signature: None,
            headers: &[],
        }
    }
}

pub fn signed(data: &[u8], call: &Call<'_>) -> Request<()> {
    let timestamp = chrono::Utc::now().timestamp() + call.offset;
    let path = call.path.split('?').next().unwrap();
    let signature = sign(KEY, timestamp, call.method, path, data);
    let mut request = Request::builder()
        .method(call.method)
        .uri(call.path)
        .header("X-Jammy-Key-Id", call.key)
        .header("X-Jammy-Timestamp", timestamp)
        .header("X-Jammy-Signature", call.signature.unwrap_or(&signature));
    for (name, value) in call.headers {
        request = request.header(*name, value.as_bytes());
    }
    request.body(()).unwrap()
}

impl Client {
    pub fn new(store: Arc<dyn Store>) -> Self {
        Self::with(store, auth("k"), Options::default())
    }

    pub fn with(store: Arc<dyn Store>, auth: Auth, options: Options) -> Self {
        let metrics = Metrics::new("instruction-api", "one", "test").unwrap();
        let router = Api::new(auth, store, options, &metrics).unwrap().router();
        Self { router, metrics }
    }

    pub async fn send(&self, request: Request<Body>) -> Reply {
        let response = self.router.clone().oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let body = to_bytes(body, 1 << 20).await.unwrap();
        Reply {
            status: parts.status.as_u16(),
            headers: parts.headers,
            body: String::from_utf8(body.into()).unwrap(),
        }
    }

    pub async fn call(&self, data: &[u8], call: Call<'_>) -> Reply {
        let request = signed(data, &call);
        self.send(request.map(|()| Body::from(data.to_vec()))).await
    }

    pub async fn post(&self, data: &[u8], headers: &[(&str, &str)]) -> Reply {
        let call = Call {
            headers,
            ..Call::default()
        };
        self.call(data, call).await
    }

    pub async fn get(&self, path: &str) -> Reply {
        let call = Call {
            method: "GET",
            path,
            ..Call::default()
        };
        self.call(b"", call).await
    }
}

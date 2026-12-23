use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Result;
use axum::Router;
use axum::extract::State;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use http::{StatusCode, header};
use tokio_util::sync::CancellationToken;

use crate::httpserver::{self, Limits};
use crate::obs::Metrics;

const DRAIN: Duration = Duration::from_secs(5);
const LIMITS: Limits = Limits {
    header: Duration::from_secs(5),
    idle: Duration::from_secs(60),
    write: Some(Duration::from_secs(5)),
};

type Live = Arc<dyn Fn() -> bool + Send + Sync>;
type Check = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync>;

#[derive(Clone)]
pub struct Admin {
    checks: Arc<BTreeMap<String, Check>>,
    draining: Arc<AtomicBool>,
    live: Live,
    metrics: Metrics,
}

impl Admin {
    pub fn new(metrics: Metrics) -> Self {
        Self {
            checks: Arc::default(),
            draining: Arc::default(),
            live: Arc::new(|| true),
            metrics,
        }
    }

    pub fn check<F, Fut>(mut self, name: &str, check: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = bool> + Send + 'static,
    {
        Arc::make_mut(&mut self.checks)
            .insert(name.to_owned(), Arc::new(move || Box::pin(check())));
        self
    }

    pub fn live(mut self, live: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.live = Arc::new(live);
        self
    }

    pub fn set_draining(&self) {
        self.draining.store(true, Ordering::Release);
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/livez", get(livez))
            .route("/readyz", get(readyz))
            .route("/metrics", get(metrics))
            .with_state(self.clone())
    }

    pub async fn start(&self, port: u16) -> Result<AdminServer> {
        let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
        let stop = CancellationToken::new();
        let router = self.router();
        let signal = stop.clone();
        let task = tokio::spawn(async move {
            let served = httpserver::serve(listener, router, LIMITS, signal, DRAIN);
            if let Err(error) = served.await {
                tracing::error!(target: "jammy", error = %error, "admin server stopped");
            }
        });
        Ok(AdminServer { stop, task })
    }
}

pub struct AdminServer {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl AdminServer {
    pub async fn shutdown(self, timeout: Duration) {
        self.stop.cancel();
        let _ = tokio::time::timeout(timeout, self.task).await;
    }
}

async fn livez(State(admin): State<Admin>) -> StatusCode {
    if (admin.live)() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn metrics(State(admin): State<Admin>) -> Response {
    match admin.metrics.render() {
        Ok(body) => (
            [(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            body,
        )
            .into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn readyz(State(admin): State<Admin>) -> Response {
    let mut results = BTreeMap::new();
    if !admin.draining.load(Ordering::Acquire) {
        let running: Vec<_> = admin
            .checks
            .iter()
            .map(|(name, check)| {
                let task = tokio::spawn(tokio::time::timeout(Duration::from_secs(1), check()));
                (name.clone(), task)
            })
            .collect();
        for (name, task) in running {
            let healthy = matches!(task.await, Ok(Ok(true)));
            results.insert(name, if healthy { "ok" } else { "fail" });
        }
    }
    let mut status = StatusCode::OK;
    if results.values().any(|result| *result == "fail") {
        status = StatusCode::SERVICE_UNAVAILABLE;
    }
    if admin.draining.load(Ordering::Acquire) {
        status = StatusCode::SERVICE_UNAVAILABLE;
        results.clear();
    }
    let state = if status == StatusCode::OK {
        "ok"
    } else {
        "fail"
    };
    let checks = serde_json::to_string(&results).expect("string map");
    let body = format!("{{\"status\":\"{state}\",\"checks\":{checks}}}\n");
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn ready(admin: &Admin) -> (u16, String) {
        let response = readyz(State(admin.clone())).await;
        let status = response.status().as_u16();
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    fn admin() -> Admin {
        Admin::new(Metrics::new("test", "one", "site").unwrap())
    }

    #[tokio::test]
    async fn readyz_tracks_dependency() {
        let up = Arc::new(AtomicBool::new(false));
        let flag = up.clone();
        let admin = admin()
            .check("db", move || {
                std::future::ready(flag.load(Ordering::SeqCst))
            })
            .check("s3", || std::future::ready(true));
        assert_eq!(
            ready(&admin).await,
            (
                503,
                "{\"status\":\"fail\",\"checks\":{\"db\":\"fail\",\"s3\":\"ok\"}}\n".into()
            )
        );
        up.store(true, Ordering::SeqCst);
        assert_eq!(
            ready(&admin).await,
            (
                200,
                "{\"status\":\"ok\",\"checks\":{\"db\":\"ok\",\"s3\":\"ok\"}}\n".into()
            )
        );
        admin.set_draining();
        assert_eq!(
            ready(&admin).await,
            (503, "{\"status\":\"fail\",\"checks\":{}}\n".into())
        );
    }

    #[tokio::test]
    async fn closes_partial_requests() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .unwrap()
            .port();
        let server = admin().start(port).await.unwrap();
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        stream
            .write_all(b"GET /livez HTTP/1.1\r\nho")
            .await
            .unwrap();
        let mut rest = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(7), stream.read_to_end(&mut rest));
        read.await.expect("connection is closed").ok();
        server.shutdown(Duration::from_secs(1)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn readyz_bounds_slow_and_panicking_checks() {
        let admin = admin()
            .check("boom", || async { panic!("check failed") })
            .check("fast", || std::future::ready(true))
            .check("slow", || async {
                tokio::time::sleep(Duration::from_secs(3)).await;
                true
            });
        let start = tokio::time::Instant::now();
        assert_eq!(
            ready(&admin).await,
            (503, "{\"status\":\"fail\",\"checks\":{\"boom\":\"fail\",\"fast\":\"ok\",\"slow\":\"fail\"}}\n".into())
        );
        assert!(start.elapsed() < Duration::from_secs(2));
    }
}

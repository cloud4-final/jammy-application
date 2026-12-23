use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Utc};
use http::{HeaderMap, Request, StatusCode};
use jammy_common::obs::Metrics;
use portal_web::history::Cache;
use portal_web::portal::{Account, Portal};
use portal_web::sites::{Site, Sites};
use portal_web::source::{PublicStatus, Source, Upstream};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep};
use tower::ServiceExt;

#[derive(Default)]
struct Fake {
    objects: Mutex<HashMap<String, String>>,
    reads: Mutex<BTreeMap<String, usize>>,
    down: Mutex<bool>,
    delay: Mutex<Duration>,
}

impl Fake {
    fn put(&self, key: &str, body: impl ToString) {
        let mut objects = self.objects.lock().unwrap();
        objects.insert(key.to_owned(), body.to_string());
    }

    fn down(&self, down: bool) {
        *self.down.lock().unwrap() = down;
    }

    fn reads(&self) -> BTreeMap<String, usize> {
        std::mem::take(&mut self.reads.lock().unwrap())
    }
}

#[async_trait]
impl Source for Fake {
    async fn read(&self, bucket: &str, key: &str) -> Result<Option<Vec<u8>>> {
        let expected = if key.starts_with("published/") {
            "reports"
        } else {
            "views"
        };
        assert_eq!(bucket, expected);
        *self
            .reads
            .lock()
            .unwrap()
            .entry(key.to_owned())
            .or_default() += 1;
        let delay = *self.delay.lock().unwrap();
        sleep(delay).await;
        if *self.down.lock().unwrap() {
            bail!("s3 down");
        }
        let objects = self.objects.lock().unwrap();
        Ok(objects.get(key).map(|body| body.clone().into_bytes()))
    }
}

struct Fixed(&'static str);

#[async_trait]
impl PublicStatus for Fixed {
    async fn fetch(&self) -> Result<Bytes> {
        Ok(Bytes::from_static(self.0.as_bytes()))
    }
}

fn portal(source: Arc<Fake>) -> Portal {
    let account = |tenant: &str| Account {
        tenant_id: tenant.into(),
        password: "pw".into(),
    };
    Portal {
        users: HashMap::from([
            ("alice".to_owned(), account("tenant-a")),
            ("ben".to_owned(), account("tenant-b")),
        ]),
        source,
        status_bucket: "views".into(),
        status_prefix: "portal/".into(),
        report_bucket: "reports".into(),
        report_prefix: String::new(),
        public_status: None,
        sites: Sites::new(),
        now: Utc::now,
        history: Cache::default(),
    }
}

struct Client {
    router: Router,
    metrics: Metrics,
}

struct Reply {
    status: u16,
    headers: HeaderMap,
    body: String,
}

impl Client {
    fn new(portal: Portal) -> Self {
        let metrics = Metrics::new("portal-web", "one", "test").unwrap();
        let router = portal.router(&metrics).unwrap();
        Self { router, metrics }
    }

    async fn call(&self, method: &str, path: &str, user: &str, password: &str) -> Reply {
        let mut request = Request::builder().method(method).uri(path);
        if !user.is_empty() {
            let token = STANDARD.encode(format!("{user}:{password}"));
            request = request.header("authorization", format!("Basic {token}"));
        }
        let request = request.body(Body::empty()).unwrap();
        let (parts, body) = self
            .router
            .clone()
            .oneshot(request)
            .await
            .unwrap()
            .into_parts();
        let body = to_bytes(body, 1 << 24).await.unwrap();
        Reply {
            status: parts.status.as_u16(),
            headers: parts.headers,
            body: String::from_utf8(body.into()).unwrap(),
        }
    }

    async fn get(&self, path: &str) -> Reply {
        self.call("GET", path, "alice", "pw").await
    }
}

fn unescaped(html: &str) -> String {
    let mut text = html.trim_end().to_owned();
    for (entity, char) in [
        ("&lt;", "<"),
        ("&#60;", "<"),
        ("&gt;", ">"),
        ("&#62;", ">"),
        ("&#34;", "\""),
        ("&#39;", "'"),
        ("&#43;", "+"),
        ("&#38;", "&"),
        ("&amp;", "&"),
    ] {
        text = text.replace(entity, char);
    }
    text
}

#[tokio::test]
async fn pages_match_the_go_output() {
    let fake = Arc::new(Fake::default());
    let id = "ess<c>&\"'+";
    let view = json!({
        "tenant_id": "tenant-a", "minute": "2026-12-20T23:00:00.120Z", "assets": [
            {"asset_id": "plant-a", "count": 60, "avg_kw": 412.345, "min_kw": 0.125, "max_kw": 500},
            {"asset_id": id, "count": 59, "avg_kw": -120.5, "min_kw": -130, "max_kw": -0.001},
            {"asset_id": "plant-z", "count": 1, "avg_kw": 10, "min_kw": 10, "max_kw": 10},
        ]
    });
    let site = |name: &str, lat, lon| Site {
        name: name.into(),
        lat,
        lon,
    };
    let sites = || {
        Sites::from([
            ("plant-a".to_owned(), site("전남 <해남>", 34.57, 126.6)),
            (id.to_owned(), site("경북 포항", 36.02, 129.34)),
            ("other".to_owned(), site("서울", 37.56, 126.97)),
        ])
    };
    let check = async |name: &str, portal: Portal, path: &str| {
        let reply = Client::new(portal).get(path).await;
        let golden = format!("{}/tests/golden/{name}.html", env!("CARGO_MANIFEST_DIR"));
        let golden = std::fs::read_to_string(golden).unwrap();
        assert_eq!(reply.status, 200);
        assert_eq!(reply.headers["content-type"], "text/html; charset=utf-8");
        assert!(!reply.body.contains(id) && !reply.body.contains("<해남>"));
        assert_eq!(unescaped(&reply.body), unescaped(&golden), "{name}");
    };
    let mapped = || Portal {
        sites: sites(),
        ..portal(fake.clone())
    };
    let full = || Portal {
        report_prefix: "published/".into(),
        public_status: Some(Box::new(Fixed(""))),
        ..mapped()
    };
    check("home_empty", portal(fake.clone()), "/").await;
    fake.put("portal/tenant-a/latest.json", &view);
    fake.put("portal/tenant-a/1m/202612202300.json", &view);
    check("metering", portal(fake.clone()), "/status").await;
    check("metering_map", mapped(), "/status").await;
    check("home_full", full(), "/").await;
    check("home_minute", full(), "/?minute=202612202300").await;
    fake.down(true);
    check("home_unavailable", full(), "/").await;
}

#[tokio::test]
async fn reads_only_the_authenticated_tenant() {
    let fake = Arc::new(Fake::default());
    fake.put(
        "portal/tenant-a/latest.json",
        r#"{"tenant_id":"tenant-a","assets":[{"asset_id":"plant-a"}]}"#,
    );
    fake.put(
        "published/tenant-a/latest.json",
        r#"{"tenant_id":"tenant-a","report":{"b": 1.50}}"#,
    );
    let client = Client::new(Portal {
        report_prefix: "published/".into(),
        ..portal(fake.clone())
    });
    for path in ["/", "/status", "/history", "/reports/latest"] {
        for (user, password) in [
            ("", ""),
            ("alice", "wrong"),
            ("mallory", "pw"),
            ("mallory", ""),
        ] {
            let reply = client.call("GET", path, user, password).await;
            assert_eq!(
                (reply.status, reply.body.as_str()),
                (401, "로그인이 필요합니다.\n")
            );
            let challenge = r#"Basic realm="jammy-portal", charset="UTF-8""#;
            assert_eq!(reply.headers["www-authenticate"], challenge);
            assert_eq!(reply.headers["cache-control"], "private, no-store");
            assert_eq!(reply.headers["x-content-type-options"], "nosniff");
        }
    }
    assert!(fake.reads().is_empty());
    assert!(
        client
            .get("/?tenant=tenant-b")
            .await
            .body
            .contains("plant-a")
    );
    let report = client.get("/reports/latest?tenant=tenant-b").await;
    assert_eq!(
        (report.status, report.body.as_str()),
        (200, r#"{"b": 1.50}"#)
    );
    let keys: Vec<_> = fake.reads().into_keys().collect();
    assert_eq!(
        keys,
        [
            "portal/tenant-a/latest.json",
            "published/tenant-a/latest.json"
        ]
    );
    for (method, path, status) in [
        ("GET", "/tenant-b", 404),
        ("GET", "/public/status", 404),
        ("POST", "/", 405),
        ("HEAD", "/", 200),
        ("GET", "/healthz", 200),
        ("GET", "/?minute=2026", 400),
        ("GET", "/?minute=202613010000", 400),
        ("GET", "/?minute=../../x", 400),
    ] {
        assert_eq!(
            client.call(method, path, "alice", "pw").await.status,
            status,
            "{path}"
        );
    }
    let metrics = client.metrics.render().unwrap();
    for labels in [
        r#"http_request_method="GET",http_response_status_code="404",http_route="unmatched""#,
        r#"http_request_method="GET",http_response_status_code="200",http_route="/healthz""#,
    ] {
        assert!(metrics.contains(labels), "{metrics}");
    }
    assert!(!metrics.contains("tenant-b"));
}

#[tokio::test]
async fn failed_and_mislabeled_objects_are_bad_gateways() {
    let fake = Arc::new(Fake::default());
    let client = Client::new(Portal {
        report_prefix: "published/".into(),
        ..portal(fake.clone())
    });
    let status = async |path| client.get(path).await.status;
    assert_eq!(
        (status("/status").await, status("/reports/latest").await),
        (404, 404)
    );
    for body in [
        "garbage",
        "{}",
        r#"{"tenant_id":"tenant-b","assets":[{"asset_id":"secret"}],"report":{}}"#,
        r#"{"tenant_id":"tenant-a","assets":1,"report":null}"#,
    ] {
        fake.put("portal/tenant-a/latest.json", body);
        fake.put("published/tenant-a/latest.json", body);
        assert_eq!(
            (status("/status").await, status("/reports/latest").await),
            (502, 502)
        );
        let home = client.get("/").await;
        assert!(home.status == 200 && !home.body.contains("secret"));
    }
    fake.down(true);
    for (path, want) in [
        ("/status", 502),
        ("/reports/latest", 502),
        ("/?minute=202612202300", 502),
        ("/", 200),
    ] {
        assert_eq!(status(path).await, want, "{path}");
    }
}

static CLOCK: AtomicI64 = AtomicI64::new(0);

fn clock() -> DateTime<Utc> {
    DateTime::from_timestamp(CLOCK.load(SeqCst), 0).unwrap()
}

fn set_clock(text: &str) {
    let time: DateTime<Utc> = text.parse().unwrap();
    CLOCK.store(time.timestamp(), SeqCst);
}

#[tokio::test(start_paused = true)]
async fn history_reports_gaps_and_caches_published_minutes() {
    set_clock("2026-12-21T06:00:30Z");
    let fake = Arc::new(Fake::default());
    let client = Client::new(Portal {
        now: clock,
        ..portal(fake.clone())
    });
    for (minute, body) in [
        (
            "0555",
            r#"{"tenant_id":"tenant-a","minute":"2026-12-21T05:54:00Z"}"#,
        ),
        ("0556", r#"{"tenant_id":"tenant-a"}"#),
        (
            "0557",
            r#"{"tenant_id":"tenant-a","minute":"2026-12-21T14:57:00+09:00","assets":[{"asset_id":"plant-a","avg_kw":10},{"asset_id":"ess-c","avg_kw":-4}]}"#,
        ),
        (
            "0559",
            r#"{"tenant_id":"tenant-b","minute":"2026-12-21T05:59:00Z"}"#,
        ),
    ] {
        fake.put(&format!("portal/tenant-a/1m/20261221{minute}.json"), body);
    }
    for bad in ["0", "61", "x", "-1"] {
        assert_eq!(
            client.get(&format!("/history?minutes={bad}")).await.status,
            400
        );
    }
    let reply = client.get("/history?minutes=5").await;
    let want = "{\"tenant_id\":\"tenant-a\",\"points\":[{\"minute\":\"2026-12-21T05:57:00Z\",\"total_kw\":6.0,\"assets\":{\"ess-c\":-4.0,\"plant-a\":10.0}}],\"missing\":4}\n";
    assert_eq!(reply.body, want);
    assert_eq!(fake.reads().len(), 5);

    let points = async |minutes: usize| {
        let reply = client.get(&format!("/history?minutes={minutes}")).await;
        let view: Value = serde_json::from_str(&reply.body).unwrap();
        (
            view["points"].as_array().unwrap().len(),
            view["missing"].as_u64().unwrap(),
        )
    };
    set_clock("2026-12-21T05:59:05Z");
    let pending = "portal/tenant-a/1m/202612210558.json";
    assert_eq!(points(2).await, (1, 0));
    assert_eq!(fake.reads(), BTreeMap::from([(pending.to_owned(), 1)]));
    fake.put(
        pending,
        r#"{"tenant_id":"tenant-a","minute":"2026-12-21T05:58:00Z"}"#,
    );
    assert_eq!(points(2).await, (2, 0));
    assert_eq!(fake.reads(), BTreeMap::from([(pending.to_owned(), 1)]));
    set_clock("2026-12-21T05:59:59Z");
    assert_eq!(points(1).await, (1, 0));
    assert!(fake.reads().is_empty());
    CLOCK.fetch_add(30, SeqCst);
    assert_eq!(points(2).await, (1, 1));
    assert_eq!(fake.reads().len(), 2);

    *fake.delay.lock().unwrap() = Duration::from_millis(100);
    let started = Instant::now();
    points(60).await;
    assert_eq!(started.elapsed().as_millis() / 100, 10);
    *fake.delay.lock().unwrap() = Duration::from_secs(60);
    let started = Instant::now();
    assert_eq!(points(60).await.0, 2);
    assert_eq!(started.elapsed().as_secs(), 4);
}

#[tokio::test]
async fn proxies_only_a_valid_public_status() {
    let upstream = Arc::new(Mutex::new((200, String::new())));
    let state = upstream.clone();
    let router = Router::new().fallback(move || {
        let (status, body) = state.lock().unwrap().clone();
        async move { (StatusCode::from_u16(status).unwrap(), body) }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/public/status", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = Client::new(Portal {
        public_status: Some(Box::new(Upstream {
            client: jammy_common::httpclient::new().unwrap(),
            url: url.parse().unwrap(),
        })),
        ..portal(Arc::default())
    });
    let now = Utc::now().format("%Y-%m-%dT%H:%M:%SZ");
    let valid = format!(
        r#"{{"service":{{"state":"available"}},"data":{{"state":"fresh","as_of":"{now}"}},"last_checked_at":"{now}"}}"#
    );
    let large = valid.clone() + &" ".repeat(9000);
    for (status, body, want) in [
        (200, valid.as_str(), 200),
        (500, &valid, 503),
        (200, "nope", 503),
        (200, &large, 503),
    ] {
        *upstream.lock().unwrap() = (status, body.to_owned());
        let reply = client.call("GET", "/public/status", "", "").await;
        assert_eq!(reply.status, want);
        assert_eq!(reply.headers["cache-control"], "no-store");
        assert_eq!(reply.headers["content-type"], "application/json");
        let expected = if want == 200 {
            valid.clone() + "\n"
        } else {
            r#"{"error":"public status unavailable"}"#.into()
        };
        assert_eq!(reply.body, expected);
    }
}

#[test]
fn rejects_invalid_environment() {
    let directory = tempfile::tempdir().unwrap();
    let users = |name: &str, body: &str| {
        let path = directory.path().join(name);
        std::fs::write(&path, body).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let valid = users("valid", r#"{"ci":{"tenant_id":"ci","password":"ci"}}"#);
    let empty = users("empty", "{}");
    let tenant = users("tenant", r#"{"ci":{"tenant_id":"../b","password":"ci"}}"#);
    for (name, value, want) in [
        ("LOG_LEVEL", "loud", "invalid LOG_LEVEL"),
        ("ADMIN_PORT", "0", "ADMIN_PORT must be between"),
        (
            "PORTAL_LISTEN_ADDR",
            "",
            "PORTAL_LISTEN_ADDR must not be empty",
        ),
        (
            "SHUTDOWN_TIMEOUT_SECONDS",
            "0",
            "invalid SHUTDOWN_TIMEOUT_SECONDS",
        ),
        ("PORTAL_USERS_FILE", "", "PORTAL_USERS_FILE is required"),
        ("PORTAL_USERS_FILE", "/missing", "read portal accounts"),
        ("PORTAL_USERS_FILE", &empty, "invalid portal accounts"),
        ("PORTAL_USERS_FILE", &tenant, "invalid portal accounts"),
        ("S3_BUCKET", "", "S3_BUCKET is required"),
        ("S3_ENDPOINT", "", "S3_ENDPOINT is required"),
        (
            "PORTAL_REPORTS_PREFIX",
            "x",
            "PORTAL_REPORTS_BUCKET is required",
        ),
        ("PUBLIC_STATUS_URL", "ftp://x", "PUBLIC_STATUS_URL must be"),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_portal-web"))
            .env_clear()
            .envs([("INSTANCE_ID", "i"), ("PORTAL_USERS_FILE", &valid)])
            .envs([("S3_BUCKET", "b"), ("S3_ENDPOINT", "http://127.0.0.1:1")])
            .env(name, value)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.starts_with(want),
            "{name}: {error}"
        );
    }
}

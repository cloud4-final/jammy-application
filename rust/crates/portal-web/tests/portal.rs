use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::sync::atomic::{AtomicI64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use aws_sdk_s3::config::Credentials;
use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::Path;
use axum::response::IntoResponse;
use axum::routing::get;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Utc};
use flate2::Compression;
use flate2::write::GzEncoder;
use futures::StreamExt;
use http::{HeaderMap, Request, StatusCode};
use jammy_common::httpserver::{self, Limits};
use jammy_common::obs::Metrics;
use portal_web::history::Cache;
use portal_web::live::{Hub, Object, Objects};
use portal_web::portal::{Account, Portal};
use portal_web::sites::{Site, Sites};
use portal_web::source::{Copied, PRIMARY_REST, PublicStatus, Source, Upstream};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;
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

    async fn list_report_objects(&self, bucket: &str, prefix: &str) -> Result<(Vec<String>, bool)> {
        assert_eq!(bucket, "reports");
        let objects = self.objects.lock().unwrap();
        let keys = objects
            .keys()
            .filter(|key| key.starts_with(prefix))
            .cloned()
            .collect();
        Ok((keys, false))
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
        session_key: [7; 32],
        source,
        status_bucket: "views".into(),
        status_prefix: "portal/".into(),
        report_bucket: "reports".into(),
        report_prefix: String::new(),
        public_status: None,
        live: None,
        sites: Sites::new(),
        operator_console: String::new(),
        now: Utc::now,
        history: Cache::new(2),
    }
}

#[derive(Default)]
struct Live {
    object: Mutex<Option<(Bytes, String)>>,
    down: Mutex<bool>,
    sent: Mutex<Vec<String>>,
}

struct Shared(Arc<Live>);

#[async_trait]
impl Objects for Shared {
    async fn fetch(&self, etag: &str) -> Result<Option<(Bytes, String)>> {
        self.0.sent.lock().unwrap().push(etag.to_owned());
        if *self.0.down.lock().unwrap() {
            bail!("unavailable");
        }
        let object = self.0.object.lock().unwrap().clone();
        Ok(object.filter(|(_, tag)| tag != etag))
    }
}

impl Live {
    fn put(&self, tag: &str, value: &Value) {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(value.to_string().as_bytes()).unwrap();
        let body = encoder.finish().unwrap().into();
        *self.object.lock().unwrap() = Some((body, tag.to_owned()));
    }
}

fn hub(live: Arc<Live>) -> Hub {
    let stop = CancellationToken::new();
    Hub::new(Box::new(Shared(live)), None, Sites::new(), 1, stop)
}

fn current(epoch: i64, as_of: &str, kw: f64) -> Value {
    json!({
        "epoch": epoch, "as_of": as_of, "minute": "2026-12-22T10:58:00+00:00",
        "tenants": {"tenant-a": [["solar-a", kw, 1]], "tenant-b": [["solar-b", 999]]},
        "summaries": {
            "tenant-a": [{"asset_id": "solar-a", "count": 60, "avg_kw": 12, "min_kw": 11, "max_kw": 13}],
            "tenant-b": [{"asset_id": "solar-b", "count": 1, "avg_kw": 999, "min_kw": 999, "max_kw": 999}],
        },
    })
}

fn minute(minute: u32, assets: usize, offset: f64) -> Value {
    let rows: Vec<_> = (0..assets)
        .map(|index| {
            let kw = 912.3456789 - index as f64 - offset;
            let kw = if index % 10 == 0 { -kw } else { kw };
            json!({
                "asset_id": format!("solar-kr-{index:03}"), "count": 60,
                "avg_kw": kw, "min_kw": kw - 11.111111, "max_kw": kw + 11.111111,
            })
        })
        .collect();
    json!({
        "epoch": 1, "as_of": format!("2026-12-22T11:{minute:02}:10Z"), "tenants": {},
        "minute": format!("2026-12-22T11:{:02}:00+00:00", minute - 1),
        "summaries": {"tenant-a": rows},
    })
}

fn followed(live: &Arc<Hub>) -> Client {
    Client::new(Portal {
        live: Some(live.clone()),
        ..portal(Arc::default())
    })
}

struct Stream(axum::body::BodyDataStream, String);

impl Stream {
    async fn next(&mut self) -> Option<String> {
        loop {
            if let Some((event, rest)) = self.1.split_once("\n\n") {
                let event = event.to_owned();
                self.1 = rest.to_owned();
                return Some(event);
            }
            let chunk = timeout(Duration::from_secs(5), self.0.next()).await;
            self.1 += std::str::from_utf8(&chunk.unwrap()?.unwrap()).unwrap();
        }
    }

    async fn event(&mut self, name: &str) -> (String, Value) {
        loop {
            let event = self.next().await.unwrap();
            if let Some((head, data)) = event.split_once(&format!("event: {name}\ndata: ")) {
                return (head.to_owned(), serde_json::from_str(data).unwrap());
            }
        }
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
            body: String::from_utf8_lossy(&body).into_owned(),
        }
    }

    async fn open(&self, path: &str, headers: &[(&str, &str)]) -> (http::response::Parts, Stream) {
        let token = STANDARD.encode("alice:pw");
        let mut request = Request::get(path).header("authorization", format!("Basic {token}"));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request.body(Body::empty()).unwrap();
        let (parts, body) = self
            .router
            .clone()
            .oneshot(request)
            .await
            .unwrap()
            .into_parts();
        (parts, Stream(body.into_data_stream(), String::new()))
    }

    async fn page(&self, path: &str, user: &str, password: &str) -> Reply {
        let token = STANDARD.encode(format!("{user}:{password}"));
        let mut request = Request::get(path).header("accept", "text/html,*/*;q=0.8");
        if !user.is_empty() {
            request = request.header("authorization", format!("Basic {token}"));
        }
        let request = request.body(Body::empty()).unwrap();
        let response = self.router.clone().oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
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
async fn pages_match_saved_html() {
    let fake = Arc::new(Fake::default());
    let id = "ess<c>&\"'+";
    let view = json!({
        "tenant_id": "tenant-a", "minute": "2026-12-20T23:00:00.120Z", "assets": [
            {"asset_id": "plant-a", "count": 60, "avg_kw": 412.345, "min_kw": 0.125, "max_kw": 500},
            {"asset_id": id, "count": 59, "avg_kw": -120.5, "min_kw": -130, "max_kw": -0.001, "kind": "ess"},
            {"asset_id": "hall-a", "count": 59, "avg_kw": 18.5, "min_kw": 18, "max_kw": 19, "kind": "datacenter"},
            {"asset_id": "plant-z", "count": 1, "avg_kw": 10, "min_kw": 10, "max_kw": 10},
        ]
    });
    let site = |name: &str, lat, lon| Site {
        name: name.into(),
        lat,
        lon,
        test_location: true,
    };
    let sites = || {
        Sites::from([
            ("plant-a".to_owned(), site("전남 <해남>", 34.57, 126.6)),
            (id.to_owned(), site("경북 포항", 36.02, 129.34)),
            ("hall-a".to_owned(), site("대전 데이터센터", 36.35, 127.38)),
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
        public_status: Some(Arc::new(Fixed(""))),
        ..mapped()
    };
    check("home_empty", portal(fake.clone()), "/").await;
    fake.put("portal/tenant-a/latest.json", &view);
    fake.put("portal/tenant-a/1m/202612202300.json", &view);
    let now = || "2026-12-21T00:00:00Z".parse().unwrap();
    check(
        "metering",
        Portal {
            now,
            ..portal(fake.clone())
        },
        "/status",
    )
    .await;
    check("metering_map", Portal { now, ..mapped() }, "/status").await;
    check("home_full", full(), "/").await;
    check("home_minute", full(), "/?minute=202612202300").await;
    let live = || Portal {
        live: Some(Arc::new(hub(Arc::default()))),
        ..full()
    };
    check("home_live", live(), "/").await;
    check("home_minute", live(), "/?minute=202612202300").await;
    fake.down(true);
    check("home_unavailable", full(), "/").await;
}

#[tokio::test]
async fn separates_solar_storage_and_datacenter_power() {
    let fake = Arc::new(Fake::default());
    fake.put(
        "portal/tenant-a/latest.json",
        json!({
            "tenant_id": "tenant-a", "minute": "2026-12-23T03:09:00Z",
            "assets": [
                {"asset_id": "plant-a", "count": 12, "avg_kw": 100},
                {"asset_id": "ess-a", "count": 12, "avg_kw": -20, "kind": "ess", "soc_pct": 62.5},
                {"asset_id": "hall-a", "count": 12, "avg_kw": 300, "kind": "datacenter"},
            ]
        }),
    );
    let client = Client::new(portal(fake));
    let status = client.get("/status").await.body;
    for want in [
        "<b>80.0 kW</b><small>ESS 충전 시 차감</small>",
        "<span>태양광 1곳</span><b>100.0 kW</b><small>발전</small>",
        "<span>ESS 1곳</span><b>20.0 kW</b><small>충전 중 · 충전율 62.5%</small>",
        "<span>데이터센터 1곳</span><b>300.0 kW</b><small>소비</small>",
        "data-kind=\"datacenter\"",
    ] {
        assert!(status.contains(want), "{want}");
    }
    let plants = client.get("/plants").await.body;
    for want in [
        "<span class=\"tag plain\">발전</span>",
        "<span class=\"tag ok\">충전</span>",
        "<span class=\"tag info\">소비</span>",
    ] {
        assert!(plants.contains(want), "{want}");
    }
    let hall = client.get("/plants?asset=hall-a").await.body;
    assert!(hall.contains("<dt>종류</dt><dd>데이터센터</dd>"));
    assert!(hall.contains("비중</dt><dd>—</dd>"));
    let storage = client.get("/plants?asset=ess-a").await.body;
    assert!(storage.contains("<dt>충전율</dt><dd>62.5%</dd>"));
}

#[tokio::test]
async fn preview_pages_use_public_status_and_authenticated_plant_data() {
    let fake = Arc::new(Fake::default());
    fake.put(
        "portal/tenant-a/latest.json",
        json!({
            "tenant_id": "tenant-a", "minute": "2026-12-23T03:09:00Z",
            "assets": [{"asset_id": "plant-a", "count": 5, "avg_kw": 12}]
        }),
    );
    let client = Client::new(Portal {
        now: || "2026-12-23T03:10:00Z".parse().unwrap(),
        public_status: Some(Arc::new(Fixed(
            r#"{"service":{"state":"available"},"data":{"state":"fresh","as_of":"2026-12-23T03:08:00Z"},"last_checked_at":"2026-12-23T03:09:00Z","internal_title":"private incident"}"#,
        ))),
        ..portal(fake)
    });
    for route in ["/plants", "/account", "/reports/archive", "/reports.csv"] {
        assert_eq!(client.call("GET", route, "", "").await.status, 401);
    }
    for route in ["/welcome", "/service-status", "/notices"] {
        let reply = client.call("GET", route, "", "").await;
        assert_eq!(reply.status, 200);
        assert!(!reply.body.contains("private incident"));
    }
    assert!(
        client
            .get("/service-status")
            .await
            .body
            .contains("이용 가능")
    );
    assert!(client.get("/plants").await.body.contains("좌표가 없습니다"));
    assert!(
        client
            .get("/plants?asset=plant-a")
            .await
            .body
            .contains("12.00 kW")
    );
    assert_eq!(client.get("/plants?asset=plant-other").await.status, 404);
    let account = client.get("/account?tenant=tenant-b").await;
    assert!(account.body.contains("tenant-a") && account.body.contains("alice"));
    assert!(!account.body.contains("tenant-b") && !account.body.contains(">pw<"));
}

#[tokio::test]
async fn portal_pages_keep_the_menu_and_public_pages_hide_the_tenant() {
    let console = "http://console.internal:8080";
    let linked = |operator_console: &str| {
        Client::new(Portal {
            operator_console: operator_console.into(),
            public_status: Some(Arc::new(Fixed(
                r#"{"service":{"state":"available"},"data":{"state":"fresh","as_of":"2026-12-23T03:08:00Z"},"last_checked_at":"2026-12-23T03:09:00Z"}"#,
            ))),
            ..portal(Arc::default())
        })
    };
    let (client, alone) = (linked(console), linked(""));
    assert_eq!(client.call("GET", "/service", "", "").await.status, 401);
    let service = client.get("/service").await;
    assert_eq!(service.status, 200);
    for text in [
        "class=\"side\"",
        "href=\"/service\" aria-current=\"page\"",
        "tenant-a",
        "등록된 공지가 없습니다",
        "href=\"http://console.internal:8080/\"",
    ] {
        assert!(service.body.contains(text), "{text}");
    }
    for path in ["/", "/plants", "/reports", "/reports/archive", "/account"] {
        let page = client.get(path).await.body;
        assert!(page.contains("class=\"user\"") && page.contains("tenant-a"));
        assert!(page.contains("class=\"switch\"") && !page.contains("href=\"/notices\""));
        assert!(!alone.get(path).await.body.contains("class=\"switch\""));
    }
    for path in ["/welcome", "/service-status", "/notices"] {
        let page = client.get(path).await.body;
        assert!(!page.contains("tenant-a") && !page.contains("alice"));
        assert!(!page.contains("class=\"side\""));
    }
    assert!(client.get("/welcome").await.body.contains(console));
    let home = alone.get("/welcome").await.body;
    assert!(home.contains("사업자 포털 열기") && !home.contains("운영자 콘솔"));
    for illustration in [
        "/assets/vpp-energy-campus.jpg",
        "/assets/vpp-reference-panels.jpg",
    ] {
        assert!(home.contains(illustration));
        let asset = alone.call("GET", illustration, "", "").await;
        assert_eq!(
            (asset.status, header(&asset, "content-type")),
            (200, "image/jpeg")
        );
    }
    let font = client
        .call("GET", "/fonts/IBMPlexSansKR-Regular.woff2", "", "")
        .await;
    assert_eq!(
        (font.status, &font.headers["content-type"]),
        (200, &"font/woff2".parse().unwrap())
    );
}

#[tokio::test]
async fn public_metering_probe_reports_freshness_without_exposing_metering() {
    use portal_web::source::MeteringStatus;

    fn now() -> DateTime<Utc> {
        "2026-12-25T02:44:00Z".parse().unwrap()
    }

    for (tenant, minute, expected) in [
        ("tenant-test", "2026-12-25T02:43:00Z", Some("fresh")),
        ("tenant-test", "2026-12-25T02:39:00Z", Some("stale")),
        ("tenant-test", "2026-12-25T02:46:00Z", Some("checking")),
        ("other-tenant", "2026-12-25T02:43:00Z", None),
    ] {
        let object = serde_json::json!({
            "tenant_id": tenant,
            "minute": minute,
            "assets": [{"asset_id": "private-asset", "avg_kw": 177.5}],
        });
        let source = Arc::new(Fake::default());
        source.put("portal/tenant-test/latest.json", object);
        let probe = MeteringStatus {
            source,
            bucket: "views".into(),
            key: "portal/tenant-test/latest.json".into(),
            tenant: "tenant-test".into(),
            now,
        };
        let client = Client::new(Portal {
            public_status: Some(Arc::new(probe)),
            now,
            ..portal(Arc::default())
        });
        let result = client.call("GET", "/public/status", "", "").await;
        if let Some(expected) = expected {
            assert_eq!(result.status, 200);
            let data: Value = serde_json::from_str(&result.body).unwrap();
            assert_eq!(data["service"]["state"], "available");
            assert_eq!(data["data"]["state"], expected);
            for value in ["private-asset", "tenant-test", "177.5"] {
                assert!(!result.body.contains(value));
            }
        } else {
            assert_eq!(result.status, 503);
        }
    }
}

#[tokio::test]
async fn browsers_get_problem_pages_with_the_same_status() {
    let client = Client::new(Portal {
        operator_console: "http://console.internal".into(),
        ..portal(Arc::default())
    });
    let refused = client.page("/plants", "alice", "wrong").await;
    assert_eq!(refused.status, 401);
    assert!(!refused.headers.contains_key("www-authenticate"));
    assert_eq!(refused.headers["cache-control"], "private, no-store");
    assert!(refused.body.contains("로그인이 필요합니다"));
    for (user, password) in [("", ""), ("alice", "wrong")] {
        let missing = client.page("/missing", user, password).await;
        assert_eq!(missing.status, 404);
        for page in [&refused.body, &missing.body] {
            assert!(!page.contains("class=\"side\"") && !page.contains("tenant-a"));
            assert!(!page.contains("console.internal"));
        }
    }
    for (path, status, text) in [
        ("/missing", 404, "화면을 찾을 수 없습니다"),
        ("/plants?asset=%3Cb%3E", 404, "발전소를 찾을 수 없습니다"),
        ("/reports?month=bad", 400, "주소를 확인해 주세요"),
    ] {
        let page = client.page(path, "alice", "pw").await;
        assert_eq!(page.status, status, "{path}");
        assert_eq!(page.headers["content-type"], "text/html; charset=utf-8");
        assert!(page.body.contains(text) && page.body.contains("class=\"side\""));
        assert!(page.body.contains("tenant-a") && !page.body.contains("<b>\""));
    }
    let plain = client.get("/missing").await;
    assert_eq!(
        (plain.status, plain.body.as_str()),
        (404, "404 page not found\n")
    );
}

#[tokio::test]
async fn archive_and_csv_do_not_leave_the_authenticated_tenant() {
    let fake = Arc::new(Fake::default());
    fake.put("published/tenant-a/2026-12/a-version.json", json!({
        "tenant_id": "tenant-a",
        "report": {"schema_version": 1, "month": "2026-12", "sample_only": true,
            "settlements": [{"asset_id": "=HYPERLINK(\"https://invalid\")", "decision": "pending"}]}
    }));
    fake.put("published/tenant-b/2026-12/private.json", "{}");
    let client = Client::new(Portal {
        report_prefix: "published/".into(),
        ..portal(fake)
    });
    let archive = client
        .get("/reports/archive?month=2026-12&tenant=tenant-b")
        .await;
    assert_eq!(archive.status, 200);
    assert!(archive.body.contains("a-version") && !archive.body.contains("private"));
    assert_eq!(
        client.get("/reports/archive?month=2026-13").await.status,
        400
    );
    assert_eq!(
        client
            .get("/reports?month=2026-12&version=%2E%2E%2Fprivate")
            .await
            .status,
        400
    );
    assert_eq!(
        client
            .get("/reports?month=2026-12&version=private")
            .await
            .status,
        404
    );
    let csv = client
        .get("/reports.csv?month=2026-12&version=a-version")
        .await;
    assert_eq!(csv.status, 200);
    assert!(
        csv.headers["content-disposition"]
            .to_str()
            .unwrap()
            .starts_with("attachment")
    );
    assert!(
        csv.body
            .contains("\"'=HYPERLINK(\"\"https://invalid\"\")\"")
    );
    assert!(csv.body.contains("시험용 샘플"));
}

#[tokio::test]
async fn shows_metering_freshness_and_the_published_settlement_sample() {
    let fake = Arc::new(Fake::default());
    fake.put(
        "portal/tenant-a/latest.json",
        json!({
            "tenant_id": "tenant-a", "minute": "2026-12-23T03:08:00Z",
            "assets": [{"asset_id": "plant-a", "count": 1}]
        }),
    );
    let row = json!({
        "asset_id": "plant-a", "valid_from": "2026-12-23T03:08:00Z", "valid_until": "2026-12-23T03:09:00Z",
        "requested_reduction_kw": 1, "observed_reduction_kw": 0, "decision": "non_compliant"
    });
    let over = json!({
        "asset_id": "plant-b", "instruction_id": "mwgl32-example", "baseline_kw": 3.3399,
        "average_power_kw": 2.002, "requested_reduction_kw": 1, "observed_reduction_kw": 1.3379,
        "decision": "compliant"
    });
    let pending = json!({
        "asset_id": "plant-c", "requested_reduction_kw": 1,
        "observed_reduction_kw": 1.5, "decision": "pending"
    });
    let within_band = json!({
        "asset_id": "plant-d", "requested_reduction_kw": 1,
        "observed_reduction_kw": 1.05, "decision": "compliant"
    });
    let slightly_under = json!({
        "asset_id": "plant-e", "requested_reduction_kw": 1,
        "observed_reduction_kw": 0.96, "decision": "non_compliant"
    });
    let report = json!({
        "schema_version": 1, "month": "2026-12", "sample_only": true,
        "coverage": {"complete_month": false}, "settlements": [row, over, pending, within_band, slightly_under]
    });
    fake.put(
        "published/tenant-a/latest.json",
        json!({"tenant_id": "tenant-a", "report": report}),
    );
    let client = Client::new(Portal {
        now: || "2026-12-23T03:10:00Z".parse().unwrap(),
        report_prefix: "published/".into(),
        ..portal(fake)
    });
    for path in ["/", "/status"] {
        let reply = client.get(path).await;
        assert_eq!(reply.status, 200);
        assert!(reply.body.contains("최근 계량 반영됨"));
        assert!(reply.body.contains("12/23 12:09 KST"));
    }
    let html = client.get("/reports?tenant=tenant-b").await;
    assert_eq!(html.status, 200);
    for text in [
        "시험용 샘플",
        "게시 범위는 월 일부",
        "1.000",
        "0.000",
        "미이행",
        "B1 정산 리포트",
        "decision-filter",
        "정산 근거",
        "미게시",
        "감축 미달 · -1.000 kW",
        "요청 초과 · +0.338 kW",
        "허용오차 초과",
        "±0.050 kW",
        "두 기준 충족",
        "data-instruction=\"mwgl32-example\"",
        "data-target=\"2.340\"",
        "data-average=\"2.002\"",
    ] {
        assert!(html.body.contains(text), "missing {text}");
    }
    assert!(!html.body.contains("요청 초과 · +0.500 kW"));
    let csv = client.get("/reports.csv").await;
    assert_eq!(csv.status, 200);
    assert!(csv.body.contains("이행,시험용 샘플,+0.338,요청 초과"));
    assert!(csv.body.contains("보류,시험용 샘플,,미확인"));
    assert!(
        csv.body
            .contains("+0.338,요청 초과,0.050,허용오차 초과,기준 미충족")
    );
    assert!(
        csv.body
            .contains("+0.050,요청 초과,0.050,허용오차 이내,두 기준 충족")
    );
    assert!(
        csv.body
            .contains("-0.040,감축 미달,0.050,허용오차 이내,기준 미충족")
    );
    let raw = client.get("/reports/latest").await;
    assert_eq!(raw.status, 200);
    assert_eq!(serde_json::from_str::<Value>(&raw.body).unwrap(), report);
}

#[tokio::test]
async fn shows_sample_flex_evidence_separately_from_settled_contributions() {
    let fake = Arc::new(Fake::default());
    let mut report = json!({
        "schema_version": 1, "month": "2026-12", "sample_only": true,
        "operating_results": [{
            "instruction_id": "ess-01", "kind": "ess_charge", "asset_id": "ess-a",
            "requested_kw": 20, "observed_kw": 20, "energy_kwh": 5, "final_soc_pct": 55,
            "decision": "compliant"
        }, {
            "instruction_id": "shift-01", "kind": "datacenter_load_shift", "asset_id": "dc-a",
            "job_id": "work-1", "deadline_met": true, "decision": "compliant"
        }],
        "delivery_evidence": [{
            "instruction_id": "ess-01", "site": "B", "epoch": 8, "ack": "duplicate"
        }],
        "recommendations": [{
            "job_id": "work-1", "forecast_version": "test-v1", "baseline_peak_kw": 125,
            "recommended_peak_kw": 90, "deadline_met": true
        }]
    });
    fake.put(
        "published/tenant-a/latest.json",
        json!({"tenant_id": "tenant-a", "report": report}),
    );
    let client = Client::new(Portal {
        now: || "2026-12-23T03:10:00Z".parse().unwrap(),
        report_prefix: "published/".into(),
        ..portal(fake.clone())
    });
    let html = client.get("/reports").await;
    assert_eq!(html.status, 200);
    for text in [
        "시험용 샘플",
        "ESS 충전",
        "5.000 kWh",
        "종료 충전율 55.000%",
        "데이터센터 작업 이동",
        "마감 준수",
        "중복 수신 · 추가 실행 0건",
        "125.000 → 90.000",
        "운영자 승인이 필요",
    ] {
        assert!(html.body.contains(text), "missing {text}");
    }
    assert!(!html.body.contains("CSV 내려받기"));

    report["sample_only"] = false.into();
    fake.put(
        "published/tenant-a/latest.json",
        json!({"tenant_id": "tenant-a", "report": report}),
    );
    let html = client.get("/reports").await;
    assert_eq!(html.status, 200);
    assert!(!html.body.contains("자원별 이행 근거"));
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
    for path in ["/", "/status", "/history", "/reports", "/reports/latest"] {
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
    let want = "{\"tenant_id\":\"tenant-a\",\"points\":[{\"minute\":\"2026-12-21T05:57:00Z\",\"total_kw\":6.0}],\"missing\":4}\n";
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
    CLOCK.fetch_add(35 * 60, SeqCst);
    assert_eq!(points(60).await.0, 2);
    assert!(!fake.reads().contains_key(pending));
    CLOCK.fetch_add(26 * 60, SeqCst);
    points(60).await;
    assert!(!fake.reads().contains_key(pending));
    set_clock("2026-12-21T06:01:00Z");
    assert_eq!(points(5).await, (2, 2));
    fake.reads();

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
        public_status: Some(Arc::new(Upstream {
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

type Views = Arc<Mutex<HashMap<String, String>>>;

async fn copied(primary: Arc<Fake>, copies: &Views) -> Copied {
    let views = copies.clone();
    let requests = Arc::new(AtomicI64::new(0));
    let view = async move |Path(name): Path<String>| {
        if requests.fetch_add(1, SeqCst) % 2 == 0 {
            return Err(StatusCode::BAD_GATEWAY);
        }
        let body = views.lock().unwrap().get(&name).cloned();
        body.ok_or(StatusCode::NOT_FOUND)
    };
    let router = Router::new().route("/views/{*name}", get(view));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Copied {
        primary,
        client: jammy_common::httpclient::new().unwrap(),
        origin,
        bucket: "views".into(),
        prefix: "portal/".into(),
        rest: Mutex::default(),
    }
}

#[tokio::test]
async fn views_come_from_the_copy_while_the_storage_is_down() {
    let latest = "portal/tenant-a/latest.json";
    let history = "portal/tenant-a/1m/202612221059.json";
    let primary = Arc::new(Fake::default());
    primary.put(latest, "primary");
    let copies = Views::default();
    let source = copied(primary.clone(), &copies).await;
    let read = async |key| source.read("views", key).await.unwrap();
    assert_eq!(read(latest).await.unwrap(), b"primary");
    assert_eq!(read(history).await, None);
    {
        let mut copies = copies.lock().unwrap();
        copies.insert("tenant-a/latest.json".into(), "copy".into());
        copies.insert("tenant-a/1m/202612221059.json".into(), "minute".into());
    }
    assert_eq!(read(latest).await.unwrap(), b"primary");
    assert_eq!(read(history).await.unwrap(), b"minute");
    *primary.delay.lock().unwrap() = Duration::from_secs(60);
    let started = Instant::now();
    assert_eq!(read(latest).await.unwrap(), b"copy");
    assert!((1..3).contains(&started.elapsed().as_secs()));
    let rest = source.rest.lock().unwrap().unwrap() - Instant::now();
    assert!(rest > Duration::from_secs(25) && rest <= PRIMARY_REST);
    primary.reads();
    let started = Instant::now();
    assert_eq!(read(latest).await.unwrap(), b"copy");
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(primary.reads().is_empty());
    *primary.delay.lock().unwrap() = Duration::ZERO;
    *source.rest.lock().unwrap() = Some(Instant::now());
    assert_eq!(read(latest).await.unwrap(), b"primary");
    primary.down(true);
    assert!(source.read("reports", "published/a").await.is_err());
    copies.lock().unwrap().clear();
    assert_eq!(read(latest).await, None);
}

#[tokio::test]
async fn pages_wait_for_the_copy_when_the_storage_hangs() {
    let primary = Arc::new(Fake::default());
    *primary.delay.lock().unwrap() = Duration::from_secs(60);
    let copies = Views::default();
    copies.lock().unwrap().insert(
        "tenant-a/latest.json".into(),
        json!({"tenant_id": "tenant-a", "minute": "2026-12-22T10:59:00+00:00", "assets": []})
            .to_string(),
    );
    let client = Client::new(Portal {
        source: Arc::new(copied(primary, &copies).await),
        ..portal(Arc::default())
    });
    assert_eq!(client.get("/status").await.status, 200);
}

#[tokio::test]
async fn both_stores_down_is_an_error() {
    let primary = Arc::new(Fake::default());
    primary.down(true);
    let mut source = copied(primary, &Views::default()).await;
    source.origin = "http://127.0.0.1:1".into();
    let client = Client::new(Portal {
        source: Arc::new(source),
        ..portal(Arc::default())
    });
    assert_eq!(client.get("/plants").await.status, 502);
}

#[tokio::test]
async fn copy_failure_does_not_look_like_a_missing_minute() {
    let primary = Arc::new(Fake::default());
    let mut source = copied(primary, &Views::default()).await;
    source.origin = "http://127.0.0.1:1".into();
    assert!(
        source
            .read("views", "portal/tenant-a/latest.json")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_report_sharing_the_portal_prefix_still_uses_garage_during_rest() {
    let primary = Arc::new(Fake::default());
    let report = "portal/reports/tenant-a/latest.json";
    primary.put(report, "garage-only report");
    let source = copied(primary, &Views::default()).await;
    *source.rest.lock().unwrap() = Some(Instant::now() + PRIMARY_REST);
    assert_eq!(
        source.read("views", report).await.unwrap().unwrap(),
        b"garage-only report"
    );
}

#[tokio::test]
async fn now_returns_only_the_tenant_and_revalidates() {
    let source = Arc::new(Live::default());
    let live = Arc::new(hub(source.clone()));
    let client = followed(&live);
    assert_eq!(client.get("/now").await.status, 503);
    source.put("1", &current(7, "2026-12-22T11:00:00Z", 12.5));
    live.refresh().await.unwrap();
    let reply = client.get("/now?tenant=tenant-b").await;
    for want in [
        r#""as_of":"2026-12-22T11:00:00Z""#,
        r#"["solar-a",12.5,1]"#,
        r#""total_kw":12,"#,
        r#""html":""#,
    ] {
        assert!(reply.body.contains(want), "{want}: {}", reply.body);
    }
    assert!(!reply.body.contains("solar-b"));
    let etag = reply.headers["etag"].to_str().unwrap();
    let (parts, mut body) = client.open("/now", &[("if-none-match", etag)]).await;
    assert_eq!(parts.status, 304);
    assert!(body.0.next().await.is_none());
    for path in ["/now", "/events"] {
        assert_eq!(client.call("GET", path, "", "").await.status, 401);
    }
    live.refresh().await.unwrap();
    assert_eq!(*source.sent.lock().unwrap(), ["", "1"]);
    for (tag, epoch, as_of, kw, want) in [
        ("2", 7, "2026-12-22T10:59:59Z", 2.0, "[\"solar-a\",12.5,1]"),
        ("3", 6, "2026-12-22T12:00:00Z", 3.0, "[\"solar-a\",12.5,1]"),
        ("4", 8, "2026-12-22T10:00:00Z", 4.5, "[\"solar-a\",4.5,1]"),
    ] {
        source.put(tag, &current(epoch, as_of, kw));
        live.refresh().await.unwrap();
        assert!(client.get("/now").await.body.contains(want), "{tag}");
    }
    *source.object.lock().unwrap() = None;
    live.refresh().await.unwrap();
    *source.down.lock().unwrap() = true;
    assert!(live.refresh().await.is_err());
}

#[tokio::test]
async fn sends_the_complete_view_once_and_then_only_numbers() {
    let source = Arc::new(Live::default());
    let live = Arc::new(hub(source.clone()));
    let client = followed(&live);
    source.put("1", &minute(1, 50, 0.0));
    live.refresh().await.unwrap();
    let (parts, mut events) = client.open("/events", &[]).await;
    assert_eq!(parts.headers["content-type"], "text/event-stream");
    assert_eq!(parts.headers["cache-control"], "private, no-store");
    assert_eq!(parts.headers["x-accel-buffering"], "no");
    let (id, first) = events.event("metering").await;
    let layout = first["layout"].as_str().unwrap().to_owned();
    assert_eq!(id, format!("id: {layout}\n"));
    assert!(first["html"].is_string() && first["v"].is_null());
    let held = format!(
        "/now?layout={layout}&have={}",
        first["version"].as_str().unwrap()
    );
    let metering = async |path: &str| {
        let body: Value = serde_json::from_str(&client.get(path).await.body).unwrap();
        body["metering"].clone()
    };
    assert!(metering("/now").await["html"].is_string());
    assert!(metering(&held).await.is_null());

    source.put("2", &minute(2, 50, 1.0));
    live.refresh().await.unwrap();
    let (_, delta) = events.event("metering").await;
    assert!(delta["html"].is_null() && delta["layout"] == layout.as_str());
    let values = delta["v"].as_array().unwrap();
    assert_eq!(values.len(), 200);
    assert_eq!((&values[0], &values[3]), (&json!(-911.35), &json!(60)));
    assert!(delta.to_string().len() < 1500);
    assert_eq!(metering(&held).await, delta);
    drop(events);
    let (_, mut resumed) = client.open("/events", &[("last-event-id", &layout)]).await;
    assert_eq!(resumed.event("metering").await.1, delta);

    source.put("3", &minute(3, 49, 1.0));
    live.refresh().await.unwrap();
    let (_, changed) = resumed.event("metering").await;
    assert!(changed["html"].is_string() && changed["layout"] != layout.as_str());
}

#[tokio::test(start_paused = true)]
async fn streams_are_repeated_limited_and_closed() {
    let source = Arc::new(Live::default());
    let stop = CancellationToken::new();
    let status = Arc::new(Fixed(
        r#"{"service":{"state":"available"},"data":{"state":"checking"},"last_checked_at":null,"alert":"secret"}"#,
    ));
    let live = Hub::new(
        Box::new(Shared(source.clone())),
        Some(status),
        Sites::new(),
        1,
        stop.clone(),
    );
    let live = Arc::new(live);
    live.refresh_status().await;
    let client = followed(&live);
    let (_, mut events) = client.open("/events", &[]).await;
    assert!(events.next().await.unwrap().starts_with("retry: "));
    assert!(
        !events
            .event("status")
            .await
            .1
            .to_string()
            .contains("secret")
    );
    let (busy, _) = client.open("/events", &[]).await;
    assert_eq!(
        (busy.status.as_u16(), busy.headers["retry-after"].as_bytes()),
        (503, &b"30"[..])
    );
    let started = Instant::now();
    tokio::spawn(async move { while events.next().await.is_some() {} })
        .await
        .unwrap();
    let lifetime = started.elapsed().as_secs();
    assert!((13 * 60..=15 * 60).contains(&lifetime), "{lifetime}");

    source.put("1", &current(7, "2026-12-22T11:00:00Z", 1.5));
    live.refresh().await.unwrap();
    let (_, mut events) = client.open("/events", &[]).await;
    let first = events.event("live").await;
    let started = Instant::now();
    assert_eq!(events.event("live").await, first);
    assert_eq!(started.elapsed().as_secs(), 5);
    stop.cancel();
    while events.next().await.is_some() {}
    assert!(!client.metrics.render().unwrap().contains("/events"));
}

#[tokio::test]
async fn an_open_stream_outlives_the_response_deadline_but_not_shutdown() {
    let stop = CancellationToken::new();
    let source = Box::new(Shared(Arc::default()));
    let mut live = Hub::new(source, None, Sites::new(), 1, stop.clone());
    live.resend = Duration::from_millis(100);
    let client = followed(&Arc::new(live));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let limit = Duration::from_millis(300);
    let limits = Limits {
        header: limit,
        idle: limit,
        write: Some(limit),
    };
    let drain = Duration::from_secs(2);
    let server = tokio::spawn(httpserver::serve(
        listener,
        client.router.clone(),
        limits,
        stop.clone(),
        drain,
    ));
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let token = STANDARD.encode("alice:pw");
    let request =
        format!("GET /events HTTP/1.1\r\nhost: x\r\nauthorization: Basic {token}\r\n\r\n");
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut received = String::new();
    while received.matches("event: ping").count() < 8 {
        let mut chunk = [0; 1024];
        let read = timeout(Duration::from_secs(5), socket.read(&mut chunk)).await;
        let read = read.unwrap().unwrap();
        assert!(read > 0, "{received}");
        received += std::str::from_utf8(&chunk[..read]).unwrap();
    }
    stop.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn reads_the_live_object_conditionally() {
    let router = Router::new()
        .route(
            "/bucket/key",
            get(|headers: HeaderMap| async move {
                if headers
                    .get("if-none-match")
                    .is_some_and(|tag| tag == "\"v1\"")
                {
                    return StatusCode::NOT_MODIFIED.into_response();
                }
                ([("etag", "\"v1\"")], "body").into_response()
            }),
        )
        .fallback(|| async {
            (
                StatusCode::NOT_FOUND,
                "<Error><Code>NoSuchKey</Code></Error>",
            )
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let credentials = Credentials::new("a", "b", None, None, "test");
    let sdk = jammy_s3::sdk("ap-northeast-2", Some(credentials), false).await;
    let endpoint = jammy_s3::Endpoint {
        url: Some(url),
        path_style: true,
        retry: false,
    };
    let client = jammy_s3::build(&sdk.unwrap(), endpoint);
    let object = |key: &str| Object {
        client: client.clone(),
        bucket: "bucket".into(),
        key: key.into(),
    };
    let first = object("key").fetch("").await.unwrap();
    assert_eq!(
        first,
        Some((Bytes::from_static(b"body"), "\"v1\"".to_owned()))
    );
    assert_eq!(object("key").fetch("\"v1\"").await.unwrap(), None);
    assert_eq!(object("missing").fetch("").await.unwrap(), None);
}

#[tokio::test]
async fn reads_accounts_from_secrets_manager() {
    let router = Router::new().fallback(|headers: HeaderMap| async move {
        let authorization = headers["authorization"].to_str().unwrap();
        assert!(authorization.contains("/ap-northeast-2/secretsmanager/"));
        assert_eq!(headers["x-amz-target"], "secretsmanager.GetSecretValue");
        json!({"Name": "portal", "SecretString": "{}"}).to_string()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_portal-web"))
        .env_clear()
        .envs([("INSTANCE_ID", "i"), ("AWS_ENDPOINT_URL", &url)])
        .envs([("AWS_ACCESS_KEY_ID", "a"), ("AWS_SECRET_ACCESS_KEY", "b")])
        .env("PORTAL_USERS_FILE", "secretsmanager://portal")
        .output()
        .await
        .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.starts_with("invalid portal accounts"), "{error}");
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
        (
            "PORTAL_USERS_FILE",
            "secretsmanager://",
            "read portal accounts: missing Secrets Manager secret name",
        ),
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
        (
            "OPERATOR_CONSOLE_URL",
            "javascript:alert(1)",
            "OPERATOR_CONSOLE_URL must be",
        ),
        (
            "OPERATOR_CONSOLE_URL",
            "http://user:pw@console",
            "OPERATOR_CONSOLE_URL must be",
        ),
        (
            "OPERATOR_CONSOLE_URL",
            "http://console/path",
            "OPERATOR_CONSOLE_URL must be",
        ),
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

const ORIGIN: &str = "http://portal.test";

impl Client {
    async fn browse(&self, method: &str, path: &str, cookie: &str, form: &[(&str, &str)]) -> Reply {
        self.browse_from(ORIGIN, method, path, cookie, form).await
    }

    async fn browse_from(
        &self,
        origin: &str,
        method: &str,
        path: &str,
        cookie: &str,
        form: &[(&str, &str)],
    ) -> Reply {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(form)
            .finish();
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "portal.test")
            .header("accept", "text/html,*/*;q=0.8")
            .header("cookie", cookie);
        if method == "POST" {
            request = request
                .header("origin", origin)
                .header("content-type", "application/x-www-form-urlencoded");
        }
        let request = request.body(Body::from(body)).unwrap();
        let response = self.router.clone().oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let body = to_bytes(body, 1 << 24).await.unwrap();
        Reply {
            status: parts.status.as_u16(),
            headers: parts.headers,
            body: String::from_utf8(body.into()).unwrap(),
        }
    }

    async fn sign_in(&self, user: &str, password: &str, next: &str) -> Reply {
        let form = [("username", user), ("password", password), ("next", next)];
        self.browse("POST", "/login", "", &form).await
    }
}

fn header<'a>(reply: &'a Reply, name: &str) -> &'a str {
    let value = reply.headers.get(name);
    value.map_or("", |value| value.to_str().unwrap())
}

fn cookie(reply: &Reply) -> String {
    let cookie = header(reply, "set-cookie");
    cookie.split(';').next().unwrap().to_owned()
}

#[tokio::test]
async fn a_browser_signs_in_returns_to_its_page_and_signs_out() {
    let client = Client::new(portal(Arc::default()));
    let home = client.page("/", "", "").await;
    assert_eq!((home.status, header(&home, "location")), (200, ""));
    assert!(home.body.contains("사업자 포털 열기") && !home.body.contains("class=\"side\""));
    assert!(home.body.contains("href=\"/login\""));
    assert!(header(&home, "cache-control").contains("no-store"));

    let sent = client.page("/plants?asset=a%26b", "", "").await;
    let login = "/login?next=%2Fplants%3Fasset%3Da%2526b";
    assert_eq!((sent.status, header(&sent, "location")), (303, login));
    let form = client.page(login, "", "").await;
    assert_eq!(
        (form.status, header(&form, "cache-control")),
        (200, "no-store")
    );
    assert!(
        form.body
            .contains("name=\"next\" value=\"/plants?asset=a%26b\"")
    );
    let expired = client.page("/login?expired=1", "", "").await;
    assert!(expired.body.contains("로그인이 만료되었습니다"));

    let refused = client.sign_in("ali\"<b>", "wrong", "/plants").await;
    assert_eq!((refused.status, cookie(&refused)), (401, String::new()));
    assert!(refused.body.contains("계정 또는 비밀번호가 맞지 않습니다"));
    assert!(refused.body.contains("value=\"ali&quot;&lt;b&gt;\""));
    assert!(refused.body.contains("name=\"next\" value=\"/plants\""));
    assert!(!refused.headers.contains_key("www-authenticate"));

    let signed = client.sign_in("alice", "pw", "/plants?asset=a%26b").await;
    let back = "/plants?asset=a%26b";
    assert_eq!((signed.status, header(&signed, "location")), (303, back));
    let set = header(&signed, "set-cookie");
    assert!(set.starts_with("jammy_portal_session="));
    assert!(set.ends_with("; Path=/; Max-Age=28800; HttpOnly; SameSite=Lax"));
    let session = cookie(&signed);
    let token = session.strip_prefix("jammy_portal_session=").unwrap();
    let fields: Vec<_> = token.split('.').collect();
    let [account, expires, signature] = fields.as_slice() else {
        panic!("expected account, expiry and signature fields");
    };
    let encoding = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    assert_eq!(encoding.decode(account).unwrap(), b"alice");
    assert!(expires.parse::<i64>().is_ok());
    assert_eq!(encoding.decode(signature).unwrap().len(), 32);
    let account = client
        .browse("GET", "/account?tenant=tenant-b", &session, &[])
        .await;
    assert_eq!(account.status, 200);
    assert!(header(&account, "cache-control").contains("no-store"));
    assert!(account.body.contains("tenant-a") && account.body.contains("alice"));
    assert!(!account.body.contains("tenant-b"));
    assert!(account.body.contains("action=\"/logout\""));
    let basic = client.page("/account", "alice", "pw").await;
    assert!(basic.status == 200 && !basic.body.contains("action=\"/logout\""));
    let again = client
        .browse("GET", "/login?next=/reports", &session, &[])
        .await;
    assert_eq!(
        (again.status, header(&again, "location")),
        (303, "/reports")
    );

    let out = client.browse("POST", "/logout", &session, &[]).await;
    assert_eq!((out.status, header(&out, "location")), (303, "/welcome"));
    let cleared = "jammy_portal_session=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax";
    assert_eq!(header(&out, "set-cookie"), cleared);
}

#[tokio::test]
async fn sessions_work_on_every_replica_and_stay_in_one_portal() {
    let first = Client::new(portal(Arc::default()));
    let session = cookie(&first.sign_in("ben", "pw", "/").await);
    let replica = Client::new(portal(Arc::default()));
    let page = replica.browse("GET", "/account", &session, &[]).await;
    assert!(page.status == 200 && page.body.contains("tenant-b"));
    let other = Client::new(Portal {
        session_key: [8; 32],
        ..portal(Arc::default())
    });
    let (name, token) = session.split_once('=').unwrap();
    let swapped = format!("jammy_operator_session={token}");
    let forged = format!("{name}={}", token.replacen('.', "x.", 1));
    for (client, cookie) in [(&other, &session), (&first, &swapped), (&first, &forged)] {
        let page = client.browse("GET", "/account", cookie, &[]).await;
        assert_eq!(
            (page.status, header(&page, "location")),
            (303, "/login?next=%2Faccount")
        );
    }
    let mixed = format!("{forged}; {session}");
    assert_eq!(
        first.browse("GET", "/account", &mixed, &[]).await.status,
        200
    );
}

#[tokio::test]
async fn login_refuses_foreign_origins_and_unsafe_targets() {
    let client = Client::new(portal(Arc::default()));
    let form = [("username", "alice"), ("password", "pw")];
    for origin in ["https://portal.test", "http://evil.test", "null"] {
        for path in ["/login", "/logout"] {
            let reply = client.browse_from(origin, "POST", path, "", &form).await;
            assert_eq!(
                (reply.status, cookie(&reply)),
                (403, String::new()),
                "{origin}"
            );
        }
    }
    for next in [
        "//evil.test",
        "https://evil.test/",
        "/\\evil.test",
        "/logout",
    ] {
        let reply = client.sign_in("alice", "pw", next).await;
        assert_eq!(
            (reply.status, header(&reply, "location")),
            (303, "/"),
            "{next}"
        );
    }
    assert_eq!(client.browse("GET", "/logout", "", &[]).await.status, 405);
    assert_eq!(client.sign_in("alice", "", "/").await.status, 400);
    let request = Request::post("/login")
        .header("host", "portal.test")
        .header("origin", "https://portal.test")
        .header("x-forwarded-proto", "https")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(Body::from("username=alice&password=pw"))
        .unwrap();
    let reply = client.router.clone().oneshot(request).await.unwrap();
    let cookie = reply.headers()["set-cookie"].to_str().unwrap();
    assert!(reply.status() == 303 && cookie.ends_with("; SameSite=Lax; Secure"));
}

#[tokio::test]
async fn repeated_login_failures_are_slowed_down() {
    let client = Client::new(portal(Arc::default()));
    for _ in 0..5 {
        assert_eq!(client.sign_in("alice", "wrong", "/").await.status, 401);
    }
    let slowed = client.sign_in("alice", "pw", "/").await;
    assert_eq!((slowed.status, cookie(&slowed)), (429, String::new()));
    assert!(header(&slowed, "retry-after").parse::<u64>().unwrap() >= 1);
    assert_eq!(client.sign_in("ben", "pw", "/").await.status, 303);
    assert_eq!(client.get("/account").await.status, 200);
}

#[tokio::test]
async fn background_requests_of_a_page_do_not_open_the_browser_login_window() {
    let client = Client::new(portal(Arc::default()));
    for (agent, challenged) in [("Mozilla/5.0 (Macintosh)", false), ("curl/8.7.1", true)] {
        for path in ["/status", "/history", "/reports/latest"] {
            let request = Request::get(path).header("accept", "*/*");
            let request = request.header("user-agent", agent);
            let request = request.body(Body::empty()).unwrap();
            let reply = client.router.clone().oneshot(request).await.unwrap();
            assert_eq!(reply.status(), 401);
            let challenge = reply.headers().contains_key("www-authenticate");
            assert_eq!(challenge, challenged, "{path}");
        }
    }
}

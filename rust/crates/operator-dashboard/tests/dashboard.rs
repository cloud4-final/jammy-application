use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::response::IntoResponse;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, TimeDelta, Timelike, Utc};
use deadpool_postgres::Pool;
use http::{HeaderMap, Request, StatusCode};
use jammy_common::dbx;
use jammy_common::hmacauth::sign;
use jammy_common::httpserver::{self, Limits};
use jammy_common::obs::Metrics;
use operator_dashboard::app::{App, query_response};
use operator_dashboard::queries::StoredInstruction;
use operator_dashboard::settings::{LineageSettings, Settings, Users, database};
use operator_dashboard::sites::{Site, Sites};
use operator_dashboard::submit::{Basis, Stored};
use serde_json::{Value, json};
use testkit::{Container, Database, docker, eventually, migrate};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SECRET: &[u8] = b"dashboard-test-secret";
const RECEIPT: &str = "{ \"status\": \"fixture\", \"instruction_id\": \"draft/one\" }\n";
const DOWN: &str = "http://127.0.0.1:1";

struct Reply {
    status: u16,
    headers: HeaderMap,
    body: String,
}

impl Reply {
    fn header(&self, name: &str) -> &str {
        self.headers
            .get(name)
            .map_or("", |value| value.to_str().unwrap())
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }
}

async fn reply(response: axum::response::Response) -> Reply {
    let (parts, body) = response.into_parts();
    let body = to_bytes(body, 1 << 24).await.unwrap();
    Reply {
        status: parts.status.as_u16(),
        headers: parts.headers,
        body: String::from_utf8_lossy(&body).into_owned(),
    }
}

#[derive(Clone)]
struct Client {
    router: Router,
    metrics: Metrics,
}

fn draft() -> String {
    let now = Utc::now();
    let text = |time: DateTime<Utc>| time.format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let (basis, until) = (text(now), text(now + TimeDelta::minutes(10)));
    format!(
        "{{ \"instruction_id\": \"draft/one\", \"target_reduction_kw\": \"12.500\", \"basis_as_of\": \"{basis}\", \"valid_from\": \"{basis}\", \"valid_until\": \"{until}\" }}\n"
    )
}

struct Current;

#[async_trait]
impl Basis for Current {
    async fn latest(&self, _: Option<&[String]>) -> Result<Option<DateTime<Utc>>> {
        Ok(Some(Utc::now()))
    }
}

fn readonly(url: &str) -> Pool {
    let settings = dbx::Settings::parse(url, 2).unwrap();
    database(settings).open().unwrap()
}

impl Client {
    fn new(pool: Pool, upstream: &str, grace: u64) -> Self {
        Self::build(upstream, grace, |settings, metrics| {
            App::new(pool, settings, metrics)
        })
    }

    fn submitting(upstream: &str) -> Self {
        let pool = readonly("postgres://a@127.0.0.1:1/a");
        Self::build(upstream, 120, |settings, metrics| {
            App::with_basis(pool, settings, metrics, Box::new(Current))
        })
    }

    fn build(
        upstream: &str,
        grace: u64,
        app: impl FnOnce(Settings, &Metrics) -> Result<App>,
    ) -> Self {
        let users = HashMap::from([("operator".to_owned(), "password".to_owned())]);
        let settings = Settings {
            users: Users(users),
            secret: SECRET.to_vec(),
            upstream: upstream.to_owned(),
            state_max_age: Duration::from_secs(60),
            grace: Duration::from_secs(grace),
            sites: Sites::from([(
                "plant-a".to_owned(),
                Site {
                    name: "전남 해남".to_owned(),
                    lat: 34.57,
                    lon: 126.6,
                    kind: None,
                    test_location: false,
                },
            )]),
            business_portal: "http://portal.test".to_owned(),
            recovery_center: "https://recovery.test".to_owned(),
            settlement_lineage: None,
            flex_schedules: None,
            session_key: [7; 32],
        };
        let metrics = Metrics::new("operator-dashboard", "one", "test").unwrap();
        let router = app(settings, &metrics).unwrap().router();
        Self { router, metrics }
    }

    fn offline() -> Self {
        Self::submitting(DOWN)
    }

    async fn send(&self, request: Request<Body>) -> Reply {
        reply(self.router.clone().oneshot(request).await.unwrap()).await
    }

    async fn call(&self, method: &str, path: &str) -> Reply {
        self.send(request(method, path, "operator", "password"))
            .await
    }

    async fn get(&self, path: &str) -> Reply {
        self.call("GET", path).await
    }

    async fn submit(&self, body: impl Into<Body>, media: &str, origin: &str) -> Reply {
        let mut request = request("POST", "/api/instructions", "operator", "password");
        *request.body_mut() = body.into();
        request
            .headers_mut()
            .insert("content-type", media.parse().unwrap());
        if !origin.is_empty() {
            request
                .headers_mut()
                .insert("origin", origin.parse().unwrap());
        }
        self.send(request).await
    }
}

fn request(method: &str, path: &str, user: &str, password: &str) -> Request<Body> {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "example.com");
    if !user.is_empty() {
        let token = STANDARD.encode(format!("{user}:{password}"));
        request = request.header("authorization", format!("Basic {token}"));
    }
    request.body(Body::empty()).unwrap()
}

#[tokio::test]
async fn error_bodies_match_the_go_golden_file() {
    let client = Client::offline();
    let upstream = Router::new().fallback(|| async {
        let body = "{\"type\":\"https://jammy.dev/problems/conflict\",\"title\":\"Conflict\",\"status\":409}\n";
        (StatusCode::CONFLICT, body)
    });
    let conflicting = Client::submitting(&listen(upstream).await);
    let json = "application/json";
    let origin = "http://example.com";
    let unavailable = query_response::<()>("/api/overview", Err(anyhow::anyhow!("refused")));
    let replies = [
        (
            "401 no credentials",
            client.send(request("GET", "/api/overview", "", "")).await,
        ),
        (
            "401 wrong password",
            client
                .send(request("GET", "/api/overview", "operator", "wrong"))
                .await,
        ),
        ("404 unknown route", client.get("/nope").await),
        ("404 missing static", client.get("/static/missing.js").await),
        (
            "404 NUL instruction id",
            client.get("/api/instructions/a%00b").await,
        ),
        ("404 NUL plant id", client.get("/api/plants/a%00b").await),
        ("405 api method", client.call("POST", "/api/overview").await),
        (
            "405 static method",
            client.call("POST", "/static/app.js").await,
        ),
        ("307 trailing slash", client.get("/api/overview/").await),
        (
            "422 invalid limit",
            client.get("/api/instructions?limit=x").await,
        ),
        ("503 database unavailable", reply(unavailable).await),
        (
            "404 resource not found",
            reply(query_response::<()>("/", Ok(None))).await,
        ),
        (
            "500 stored instruction",
            reply(query_response::<()>("/", Err(StoredInstruction.into()))).await,
        ),
        (
            "submit 415",
            client.submit(draft(), "text/plain", origin).await,
        ),
        (
            "submit 403",
            client.submit(draft(), json, "http://other").await,
        ),
        (
            "submit 413",
            client.submit(padded(65537), json, origin).await,
        ),
        ("submit 422", client.submit("{}", json, origin).await),
        ("submit 502", client.submit(draft(), json, origin).await),
        (
            "submit upstream 409",
            conflicting.submit(draft(), json, origin).await,
        ),
    ];
    let golden =
        include_str!("../../../../apps/operator-dashboard/testdata/error_bodies_golden.json");
    let golden: Vec<Value> = serde_json::from_str(golden).unwrap();
    let mut golden: HashMap<_, _> = golden
        .iter()
        .map(|case| (case["name"].as_str().unwrap(), case))
        .filter(|(name, _)| !name.starts_with("admin"))
        .collect();
    for (name, reply) in replies {
        let got = json!({
            "name": name, "status": reply.status, "body": reply.body,
            "content_type": reply.header("content-type"), "allow": reply.header("allow"),
            "www_authenticate": reply.header("www-authenticate"),
        });
        assert_eq!(&got, golden.remove(name).unwrap());
    }
    assert!(golden.is_empty(), "{golden:?}");
}

#[tokio::test]
async fn every_public_route_requires_authentication() {
    let client = Client::offline();
    for path in [
        "/",
        "/static/app.js",
        "/api/overview",
        "/api/system",
        "/api/audit",
    ] {
        for (user, password) in [("", ""), ("unknown", "password"), ("operator", "wrong")] {
            let reply = client.send(request("GET", path, user, password)).await;
            assert_eq!(reply.status, 401);
            let policy = "default-src 'self'; frame-ancestors 'none'";
            assert_eq!(reply.header("content-security-policy"), policy);
            assert_eq!(reply.header("x-content-type-options"), "nosniff");
            let cache = if path == "/" || path.starts_with("/api/") {
                "no-store"
            } else {
                ""
            };
            assert_eq!(reply.header("cache-control"), cache);
        }
    }
    client
        .send(request("GET", "/api/instructions/some/id", "", ""))
        .await;
    let metrics = client.metrics.render().unwrap();
    let labels = r#"http_request_method="GET",http_response_status_code="401",http_route="/api/instructions/""#;
    assert!(metrics.contains(labels), "{metrics}");
}

#[tokio::test]
async fn serves_embedded_assets() {
    let client = Client::offline();
    for (path, media, file) in [
        ("/", "text/html; charset=utf-8", "index.html"),
        ("/static/app.js", "text/javascript; charset=utf-8", "app.js"),
        ("/static//app.css", "text/css; charset=utf-8", "app.css"),
        (
            "/static/shared.css",
            "text/css; charset=utf-8",
            "shared.css",
        ),
        ("/static/favicon.svg", "image/svg+xml", "favicon.svg"),
        (
            "/static/theme.js",
            "text/javascript; charset=utf-8",
            "theme.js",
        ),
    ] {
        let reply = client.get(path).await;
        assert_eq!((reply.status, reply.header("content-type")), (200, media));
        let source = format!("{}/static/{file}", env!("CARGO_MANIFEST_DIR"));
        assert_eq!(reply.body, std::fs::read_to_string(source).unwrap());
        let text = reply.body.replace("http://www.w3.org/2000/svg", "");
        for forbidden in ["http://", "https://", "innerHTML"] {
            assert!(!text.contains(forbidden), "{path}");
        }
        let mut again = request("GET", path, "operator", "password");
        again
            .headers_mut()
            .insert("if-none-match", reply.headers["etag"].clone());
        assert_eq!(client.send(again).await.status, 304);
    }
}

#[tokio::test]
async fn serves_settlement_lineage_in_the_authenticated_operator_shell() {
    assert_eq!(
        Client::offline().get("/settlement-lineage").await.status,
        404
    );
    let password = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(password.path(), "catalog-fixture\n").unwrap();
    let client = Client::build(DOWN, 120, |mut settings, metrics| {
        settings.settlement_lineage = Some(LineageSettings {
            origin: DOWN.to_owned(),
            email: "fixture@example.com".to_owned(),
            password_file: password.path().to_string_lossy().into_owned(),
        });
        App::new(readonly("postgres://a@127.0.0.1:1/a"), settings, metrics)
    });
    let anonymous = client
        .send(request("GET", "/settlement-lineage", "", ""))
        .await;
    assert_eq!(anonymous.status, 401);
    let workspace = client.get("/settlement-lineage").await;
    assert_eq!(workspace.status, 200);
    assert_eq!(workspace.body, client.get("/").await.body);
    assert!(workspace.body.contains("id=\"lineage-workspace\""));
}

#[tokio::test]
async fn names_the_signed_in_user() {
    let client = Client::offline();
    let reply = client.get("/api/session").await;
    assert_eq!(
        (reply.status, reply.body.trim()),
        (
            200,
            r#"{"business_portal":"http://portal.test","recovery_center":"https://recovery.test","session":false,"user":"operator"}"#
        )
    );
    let font = client.get("/static/IBMPlexSansKR-Regular.woff2").await;
    assert_eq!(
        (font.status, font.header("content-type")),
        (200, "font/woff2")
    );
}

#[test]
fn a_retried_submission_reuses_its_body() {
    let root = env!("CARGO_MANIFEST_DIR");
    let output = std::process::Command::new("node")
        .arg(format!("{root}/tests/retry_body.js"))
        .arg(format!("{root}/static/app.js"))
        .output()
        .expect("node is installed");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn listen(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{address}")
}

type Upstream = Arc<std::sync::Mutex<(u16, String, Vec<(HeaderMap, String)>)>>;

async fn receive(State(state): State<Upstream>, request: Request<Body>) -> impl IntoResponse {
    let target = request.uri().to_string();
    assert_eq!(
        (request.method().as_str(), target.as_str()),
        ("POST", "/v1/instructions")
    );
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, 1 << 20).await.unwrap();
    let mut state = state.lock().unwrap();
    state
        .2
        .push((parts.headers, String::from_utf8(body.into()).unwrap()));
    let headers = [("x-jammy-internal", "private"), ("location", "/elsewhere")];
    (
        StatusCode::from_u16(state.0).unwrap(),
        headers,
        state.1.clone(),
    )
}

#[tokio::test]
async fn submissions_are_signed_and_forwarded_untouched() {
    let state = Upstream::default();
    let upstream = listen(Router::new().fallback(receive).with_state(state.clone())).await;
    let client = Client::submitting(&upstream);
    let draft = draft();
    let origin = "http://example.com";
    let padded = padded(65536);
    for (status, body) in [
        (202, draft.as_str()),
        (200, &draft),
        (307, &draft),
        (409, &draft),
        (422, &draft),
        (500, &draft),
        (202, &padded),
    ] {
        *state.lock().unwrap() = (status, RECEIPT.into(), Vec::new());
        let reply = client
            .submit(body.to_owned(), "application/json; charset=utf-8", origin)
            .await;
        assert_eq!((reply.status, reply.body.as_str()), (status, RECEIPT));
        let media = if status >= 400 {
            "application/problem+json"
        } else {
            "application/json"
        };
        assert_eq!(reply.header("content-type"), media);
        assert_eq!(reply.header("cache-control"), "no-store");
        assert_eq!(reply.header("x-jammy-internal"), "");
        let requests = std::mem::take(&mut state.lock().unwrap().2);
        let [(headers, received)] = &requests[..] else {
            panic!("{requests:?}")
        };
        assert_eq!(received, body);
        let timestamp: i64 = headers["x-jammy-timestamp"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!((Utc::now().timestamp() - timestamp).abs() < 5);
        assert_eq!(headers["x-jammy-key-id"], "dashboard");
        assert_eq!(
            headers["x-jammy-signature"],
            sign(
                SECRET,
                timestamp,
                "POST",
                "/v1/instructions",
                body.as_bytes()
            )
        );
        assert_eq!(headers["content-type"], "application/json");
        assert!(!headers.contains_key("authorization"));
    }
    *state.lock().unwrap() = (200, "<html>unexpected</html>".into(), Vec::new());
    let reply = client
        .submit(draft.clone(), "application/json", origin)
        .await;
    assert_eq!(reply.status, 502);
    state.lock().unwrap().2.clear();
    let nul = draft.replace("draft/one", "bad\\u0000id");
    for (body, origin, status) in [
        (nul.as_str(), "http://example.com", 422),
        (&draft, "null", 403),
        (&draft, "", 403),
        (&draft, "http://example.com:444", 403),
        (&draft, "http://u@example.com", 403),
        (&draft, "ftp://example.com", 403),
    ] {
        let reply = client
            .submit(body.to_owned(), "application/json", origin)
            .await;
        assert_eq!(reply.status, status, "{origin}");
    }
    assert!(state.lock().unwrap().2.is_empty());
}

#[tokio::test]
async fn an_unauthorized_request_with_a_stalled_body_is_closed() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let limit = Duration::from_secs(5);
    let limits = Limits {
        header: limit,
        idle: limit,
        write: Some(limit),
    };
    let stop = CancellationToken::new();
    tokio::spawn(httpserver::serve(
        listener,
        Client::offline().router,
        limits,
        stop,
        limit,
    ));
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let head = "POST /api/instructions HTTP/1.1\r\nHost: dashboard\r\nContent-Length: 100\r\n\r\n";
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut response = String::new();
    let read = stream.read_to_string(&mut response);
    tokio::time::timeout(Duration::from_secs(10), read)
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 401 "), "{response}");
}

fn mask_windows(body: &str) -> String {
    let mut masked = body.to_owned();
    for name in ["window_start", "window_end"] {
        let field = format!("\"{name}\":\"");
        let parts: Vec<_> = masked.split(&field).map(str::to_owned).collect();
        let rest = parts[1..].iter().map(|part| {
            let (time, rest) = part.split_once('"').unwrap();
            assert!(time.ends_with('Z') && time.parse::<chrono::DateTime<Utc>>().is_ok());
            format!("{field}<timestamp>\"{rest}")
        });
        masked = parts[0].clone() + &rest.collect::<String>();
    }
    masked
}

async fn check_golden(client: &Client, cases: &[(&str, String, u16)]) {
    let root = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../apps/operator-dashboard/testdata/api_golden"
    );
    for (name, path, status) in cases {
        let reply = client.get(path).await;
        let want = std::fs::read_to_string(format!("{root}/{name}.json")).unwrap();
        assert_eq!(
            (reply.status, mask_windows(&reply.body)),
            (*status, want),
            "{name}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn responses_match_the_go_golden_files() {
    let database = Database::migrated().await;
    let client = Client::new(readonly(&database.url), DOWN, 120);
    let case = |name, path: &str, status| (name, path.to_owned(), status);
    let empty = [
        case("empty_overview", "/api/overview", 200),
        case("empty_ranking", "/api/ranking", 200),
        case("empty_instructions", "/api/instructions", 200),
        case("empty_anomalies", "/api/anomalies", 200),
        case(
            "empty_instruction_detail",
            "/api/instructions/round%2Fone",
            404,
        ),
        case("empty_plant", "/api/plants/plant-a", 404),
    ];
    check_golden(&client, &empty).await;
    let long = "long-id-".repeat(25);
    let seed = include_str!("golden.sql").replace("{long}", &format!("round/{long}"));
    let stale = client.get("/api/overview").await.body;
    let uncached = client.get("/api/overview?other=1").await;
    assert_eq!(
        (&uncached.body, uncached.header("x-jammy-as-of")),
        (&stale, "")
    );
    database.execute(&seed).await;
    assert_eq!(client.get("/api/overview").await.body, stale);
    let uncached = client.get("/api/overview?other=1").await;
    assert_ne!(uncached.body, stale);
    let as_of: DateTime<Utc> = uncached.header("x-jammy-as-of").parse().unwrap();
    assert!(
        (Utc::now() - as_of).abs() < TimeDelta::minutes(5),
        "{as_of}"
    );
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let plant = |plant: &str, id: &str| format!("/api/plants/{plant}?instruction_id={id}");
    let long = format!("round%2F{long}");
    let cases = [
        case("overview", "/api/overview", 200),
        case("ranking", "/api/ranking", 200),
        case("instructions", "/api/instructions", 200),
        case("instructions_limit_one", "/api/instructions?limit=1", 200),
        case("instruction_detail", "/api/instructions/round%2Fone", 200),
        case("instruction_detail", "/api/instructions/round/one", 200),
        case(
            "instruction_detail_long_id",
            &format!("/api/instructions/{long}"),
            200,
        ),
        case(
            "instruction_detail_without_commands",
            "/api/instructions/targeted",
            200,
        ),
        case("anomalies", "/api/anomalies", 200),
        case("anomalies_narrow_window", "/api/anomalies?minutes=1", 200),
        case("plant_recent", "/api/plants/plant-a", 200),
        case("plant_without_ranking", "/api/plants/plant-zero", 200),
        case("plant_stale_state", "/api/plants/plant-idle", 200),
        case(
            "plant_selected_measured",
            &plant("plant-a", "round%2Fone"),
            200,
        ),
        case(
            "plant_selected_unmeasured",
            &plant("plant-b", "round%2Fone"),
            200,
        ),
        case(
            "plant_selected_pending",
            &plant("plant-zero", "round%2Fone"),
            200,
        ),
        case(
            "plant_selected_no_data",
            &plant("plant-idle", "round%2Fone"),
            200,
        ),
        case(
            "plant_selected_targeted",
            &plant("plant-a", "targeted"),
            200,
        ),
        case(
            "plant_selected_not_targeted",
            &plant("plant-b", "targeted"),
            200,
        ),
        case("plant_selected_long_id", &plant("plant-a", &long), 200),
        case("instruction_unknown", "/api/instructions/unknown", 404),
        case("plant_unknown", "/api/plants/unknown", 404),
        case("plant_other_profile", "/api/plants/wind-x", 404),
        case(
            "plant_unknown_instruction",
            &plant("plant-a", "unknown"),
            404,
        ),
    ];
    check_golden(&client, &cases).await;
    routes_are_unchanged(&client).await;

    let pool = readonly(&database.url);
    let connection = pool.get().await.unwrap();
    let write = connection.batch_execute("DELETE FROM jammy.assets").await;
    assert_eq!(write.unwrap_err().code().unwrap().code(), "25006");
    let slow = connection.batch_execute("SELECT pg_sleep(6)").await;
    assert_eq!(slow.unwrap_err().code().unwrap().code(), "57014");
    database
        .execute(
            "INSERT INTO jammy.incidents (routing_key, profile, kind, window_start, window_end, details)
             VALUES ('plant-a', 'solar', 'drop', '-infinity', 'infinity', '{}');
             UPDATE jammy.instructions SET valid_until = 'infinity', body = 'null' WHERE instruction_id = 'targeted'",
        )
        .await;
    let anomalies = client.get("/api/anomalies?minutes=1440").await.json();
    assert_eq!(
        (&anomalies[0]["window_start"], &anomalies[0]["window_end"]),
        (&json!(-1), &json!(1))
    );
    let detail = client.get("/api/instructions/targeted").await.json();
    assert_eq!(detail["valid_until"], 1);
    assert_eq!(client.get(&plant("plant-a", "targeted")).await.status, 500);
    database
        .execute("UPDATE jammy.instructions SET body = '{}' WHERE instruction_id = 'targeted'")
        .await;
    assert_eq!(client.get(&plant("plant-a", "targeted")).await.status, 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn system_reports_missing_records_and_survives_one_failure() {
    let database = Database::migrated().await;
    let client = Client::new(readonly(&database.url), DOWN, 120);
    let empty = client.get("/api/system").await;
    assert_eq!(empty.status, 200);
    let items = &empty.json()["items"];
    assert_eq!(items["metering"]["last_event_at"], Value::Null);
    assert_eq!(items["summary"]["last_minute"], Value::Null);
    assert_eq!(items["dispatch"]["leaders"], json!([]));
    assert_eq!(items["leases"], json!([]));
    assert_eq!(items["archive"], json!({}));
    assert_eq!(items["quarantine"]["day_count"], 0);
    database
        .execute(
            "INSERT INTO jammy.assets VALUES ('a', 't', 'solar', 1), ('b', 't', 'solar', 1), ('c', 't', 'solar', 1);
             INSERT INTO jammy.latest_state (routing_key, profile, primary_value, event_time)
             VALUES ('a', 'solar', 1, now()), ('b', 'solar', 1, now() - interval '2 hours');
             INSERT INTO jammy.leader_generation VALUES ('dispatcher', 3, 'pod-1', now());
             INSERT INTO jammy.site_lease_state VALUES ('site-a', true, 5, true, now());
             INSERT INTO jammy.quarantine (ingest_id, batch_id, reason, raw, received_at)
             VALUES ('i', 'b', 'r', 'secret', now()), ('i', 'b', 'r', 'secret', now() - interval '2 days');
             INSERT INTO jammy.instructions
                 (instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source)
             VALUES ('one', '{}', 'h', 1, now(), now() + interval '10 minutes', 'dispatching', 'sqs');
             INSERT INTO jammy.commands VALUES (gen_random_uuid(), 'one', 'a', 1, 1, 1, 'pending');
             DROP TABLE jammy.archive_exports;",
        )
        .await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let reply = client.get("/api/system").await;
    assert_eq!(reply.status, 200);
    assert!(!reply.body.contains("secret"));
    let items = &reply.json()["items"];
    assert_eq!(items["archive"], Value::Null);
    assert_eq!(items["metering"]["plant_count"], 3);
    assert_eq!(items["metering"]["silent_count"], 2);
    assert_eq!(items["dispatch"]["pending_commands"], 1);
    assert_eq!(items["dispatch"]["leaders"][0]["generation"], 3);
    assert_eq!(items["leases"][0]["fenced"], true);
    assert_eq!(items["quarantine"]["day_count"], 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn audit_filters_and_pages_in_time_order() {
    let database = Database::migrated().await;
    let client = Client::new(readonly(&database.url), DOWN, 120);
    database
        .execute(
            "INSERT INTO jammy.instructions
                 (instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source, received_at)
             VALUES ('one', '{}', 'h', 5, now(), now(), 'dispatched', 'https', now() - interval '30 minutes'),
                    ('old', '{}', 'h', 5, now(), now(), 'expired', 'sqs', now() - interval '3 hours');
             INSERT INTO jammy.commands
             SELECT gen_random_uuid(), 'one', 'p' || g, 1, 1, 1, CASE WHEN g > 58 THEN 'timeout' ELSE 'acked' END,
                    now() - interval '20 minutes', now()
             FROM generate_series(1, 60) g;
             INSERT INTO jammy.commands
             SELECT gen_random_uuid(), 'one', 'q' || g, 1, 1, 1, 'acked',
                    now() - interval '25 minutes' - g * interval '1 second', now()
             FROM generate_series(1, 60) g;
             INSERT INTO jammy.compliance VALUES ('one', 'p1', 1, 0.5, 'not_met', now() - interval '10 minutes');
             INSERT INTO jammy.control_events (event_type, site_id, instruction_id, data, occurred_at)
             VALUES ('instruction.status', 's', 'one', '{\"status\":\"dispatched\"}', now() - interval '5 minutes'),
                    ('command.result', 's', 'one', '{\"status\":\"acked\"}', now());",
        )
        .await;
    let kinds = |value: &Value| -> Vec<String> {
        let events = value["events"].as_array().unwrap();
        let kinds = events.iter().map(|event| event["kind"].as_str().unwrap());
        kinds.map(str::to_owned).collect()
    };
    let first = client.get("/api/audit?minutes=60").await.json();
    assert_eq!(
        kinds(&first)[..3],
        ["instruction.status", "compliance", "command"]
    );
    assert_eq!(
        (kinds(&first).len(), &first["more"]),
        (50, &Value::Bool(true))
    );
    let group = &first["events"][2];
    assert_eq!(group["plant_count"], 60);
    assert_eq!(group["results"], json!({"acked": 58, "timeout": 2}));
    assert_eq!(group["reduction_kw"], "60.000");
    assert_eq!(group["plants"].as_array().unwrap().len(), 50);
    assert_eq!(first["events"][1]["plants"][0]["asset_id"], "p1");
    assert_eq!(first["events"][1]["plants"][0]["result"], "not_met");
    let second = client.get("/api/audit?minutes=60&page=2").await.json();
    assert_eq!(kinds(&second).len(), 14);
    assert_eq!(kinds(&second)[13], "instruction");
    assert_eq!(second["events"][0]["plants"].as_array().unwrap().len(), 1);
    assert_eq!(second["more"], false);
    let old = client.get("/api/audit?instruction_id=old").await.json();
    assert_eq!(kinds(&old), ["instruction"]);
    assert_eq!(old["events"][0]["source"], "sqs");
    let control = client.get("/api/audit?kind=control").await.json();
    assert_eq!(kinds(&control), ["instruction.status"]);
    for (query, status) in [
        ("kind=other", 400),
        ("instruction_id=%00", 400),
        ("page=0", 422),
        ("page=101", 422),
        ("minutes=10081", 422),
    ] {
        let reply = client.get(&format!("/api/audit?{query}")).await;
        assert_eq!(reply.status, status, "{query}");
    }
    database.execute("DROP TABLE jammy.control_events").await;
    let partial = client.get("/api/audit?minutes=60").await.json();
    assert_eq!(partial["control_available"], false);
    assert_eq!(kinds(&partial)[0], "compliance");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_submission_needs_a_fresh_basis_for_every_target() {
    let database = Database::migrated().await;
    database
        .execute(
            "INSERT INTO jammy.assets VALUES ('solar-a','tenant-a','solar',100),
                ('solar-b','tenant-a','solar',100);
             INSERT INTO jammy.latest_state VALUES
                ('solar-a','solar',40,now() - interval '1000 seconds',now()),
                ('solar-b','solar',40,now(),now())",
        )
        .await;
    let stored = Stored {
        pool: readonly(&database.url),
        max_age: Duration::from_secs(1800),
    };
    let latest = async |keys: Option<&[&str]>| {
        let keys = keys.map(|keys| keys.iter().map(|key| (*key).to_owned()).collect::<Vec<_>>());
        stored.latest(keys.as_deref()).await.unwrap().is_some()
    };
    assert!(!latest(Some(&["solar-a", "solar-b"])).await);
    assert!(latest(Some(&["solar-b", "solar-b"])).await);
    assert!(latest(Some(&[])).await && latest(None).await);
    let client = Client::new(readonly(&database.url), DOWN, 120);
    let origin = "http://example.com";
    let json = "application/json";
    let targeted = draft().replace(" }", ", \"routing_keys\": [\"solar-a\"] }");
    let refused = client.submit(targeted, json, origin).await;
    assert_eq!(refused.status, 422);
    assert_eq!(
        refused.json()["type"],
        "https://jammy.dev/problems/invalid_basis"
    );
    let late = draft().replace("basis_as_of", "BASIS_AS_OF");
    let refused = client.submit(late, json, origin).await;
    assert_eq!(
        refused.json()["type"],
        "https://jammy.dev/problems/invalid_submission_time"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn trend_sums_plant_averages_per_complete_minute() {
    let database = Database::migrated().await;
    let client = || Client::new(readonly(&database.url), DOWN, 120);
    assert_eq!(client().get("/api/trend").await.body.trim(), "[]");
    database
        .execute("SELECT jammy.ensure_partitions('3 hours', '3 hours')")
        .await;
    database
        .execute(
            "INSERT INTO jammy.summary_1m (profile, routing_key, minute, count, sum, min, max)
             SELECT v.profile, v.key, date_trunc('minute', now()) - make_interval(mins => v.ago),
                    v.count, v.sum, 0, 0
             FROM (VALUES
                 ('solar', 'plant-a', 90, 2, 20), ('solar', 'plant-a', 10, 2, 20),
                 ('solar', 'plant-b', 10, 4, 10), ('solar', 'plant-c', 10, 1, -5),
                 ('solar', 'plant-d', 10, 0, 0), ('synth-small', 'wind-x', 10, 1, 99),
                 ('solar', 'plant-a', 9, 1, 7), ('solar', 'plant-a', 0, 1, 50)
             ) v(profile, key, ago, count, sum)",
        )
        .await;
    let client = client();
    let first = client.get("/api/trend").await;
    assert_eq!(first.status, 200);
    let points = first.json();
    let points = points.as_array().unwrap();
    let values: Vec<_> = points
        .iter()
        .map(|point| (&point["plant_count"], &point["power_kw"]))
        .collect();
    assert_eq!(
        values,
        [(&json!(3), &json!("12.500")), (&json!(1), &json!("7.000"))]
    );
    let minute =
        |point: &Value| -> DateTime<Utc> { point["minute"].as_str().unwrap().parse().unwrap() };
    assert_eq!(
        minute(&points[1]) - minute(&points[0]),
        TimeDelta::minutes(1)
    );
    database.execute("DELETE FROM jammy.summary_1m").await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    for path in ["/api/trend", "/api/trend?other=1"] {
        assert_eq!(client.get(path).await.body, first.body, "{path}");
    }
}

async fn routes_are_unchanged(client: &Client) {
    for (method, path, status, location, allow) in [
        (
            "GET",
            "/api/overview/",
            307,
            "http://example.com/api/overview",
            "",
        ),
        (
            "GET",
            "/api/anomalies/?minutes=5",
            307,
            "http://example.com/api/anomalies?minutes=5",
            "",
        ),
        ("GET", "/static", 307, "http://example.com/static/", ""),
        ("GET", "/api/instructions//", 404, "", ""),
        ("GET", "/api/instructions/", 404, "", ""),
        ("GET", "/nope/", 404, "", ""),
        ("HEAD", "/", 405, "", "GET"),
        ("HEAD", "/static/app.js", 200, "", ""),
        ("DELETE", "/static/app.js", 405, "", ""),
        ("HEAD", "/api/overview", 405, "", "GET"),
        ("PUT", "/api/instructions", 405, "", "GET"),
        ("POST", "/api/instructions/round%2Fone", 405, "", "GET"),
        ("DELETE", "/api/plants/plant-a", 405, "", "GET"),
        ("GET", "/api/instructions/..", 404, "", ""),
        ("GET", "/api/instructions/../round/one", 404, "", ""),
        ("GET", "/api/plants/", 404, "", ""),
        ("GET", "/api/plants/plant-a/", 404, "", ""),
        ("GET", "/api/plants/%zz", 400, "", ""),
        ("GET", "/api/instructions?limit=0", 422, "", ""),
        ("GET", "/api/instructions?limit=201&limit=1.0", 200, "", ""),
        ("GET", "/api/anomalies?minutes=1441", 422, "", ""),
    ] {
        let reply = client.call(method, path).await;
        let got = (
            reply.status,
            reply.header("location"),
            reply.header("allow"),
        );
        assert_eq!(got, (status, location, allow), "{method} {path}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn explains_every_allocation_reason() {
    let database = Database::migrated().await;
    database
        .execute("SELECT jammy.ensure_partitions('3 hours', '24 hours')")
        .await;
    let now = Utc::now()
        .with_second(0)
        .unwrap()
        .with_nanosecond(0)
        .unwrap();
    let start = now - TimeDelta::minutes(45) + TimeDelta::seconds(30);
    let seed = include_str!("reasons.sql")
        .replace("{now}", &now.to_rfc3339())
        .replace("{start}", &start.to_rfc3339())
        .replace("{end}", &(now - TimeDelta::minutes(30)).to_rfc3339())
        .replace("{old}", &(now - TimeDelta::hours(48)).to_rfc3339());
    database.execute(&seed).await;
    let client = Client::new(readonly(&database.url), DOWN, 120);
    let plant = async |client: &Client, asset: &str, id: &str| {
        client
            .get(&format!("/api/plants/{asset}?instruction_id={id}"))
            .await
            .json()
    };
    for (asset, code) in [
        ("pending", "pending"),
        ("stale_epoch", "stale_epoch"),
        ("timeout", "timeout"),
        ("error", "error"),
        ("not_met", "not_met"),
        ("no_data", "no_data"),
        ("awaiting_compliance", "awaiting_compliance"),
        ("met", "met"),
        ("no_command", "not_reached"),
    ] {
        assert_eq!(
            plant(&client, asset, "round/one").await["reason"],
            json!({"code": code})
        );
    }
    let excluded = plant(&client, "excluded", "round/one").await;
    assert_eq!(
        excluded["reason"],
        json!({"code": "excluded", "reasons": ["drop"]})
    );
    assert_eq!(
        plant(&client, "met", "old").await["reason"],
        json!({"code": "no_allocation"})
    );
    let text = |minutes| {
        (now - TimeDelta::minutes(minutes))
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string()
    };
    let exact = Client::new(readonly(&database.url), DOWN, 150);
    for client in [&client, &exact] {
        let selected = plant(client, "met", "round/one").await;
        assert_eq!(selected["measurement"]["baseline_at"], text(46));
        assert_eq!(selected["measurement"]["observed_at"], text(42));
        assert_eq!(selected["measurement"]["observed_power_kw"], "10.500");
        assert_eq!(selected["series"].as_array().unwrap().len(), 2);
    }
    let recent = client.get("/api/plants/met").await.json();
    assert_eq!(recent["series"].as_array().unwrap().len(), 4);
    let overview = client.get("/api/overview").await.json();
    assert_eq!(
        (&overview["total_power_kw"], &overview["plant_count"]),
        (&json!("18.500"), &json!(10))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn follows_the_promoted_standby() {
    let network = format!("jammy-dash-failover-{}", std::process::id());
    let _network = Network::new(&network);
    let (first, second) = (format!("{network}-a"), format!("{network}-b"));
    let image = "postgres:17.12-trixie";
    let common = [
        "--network",
        &network,
        "-p",
        "127.0.0.1::5432",
        "-e",
        "POSTGRES_PASSWORD=test",
    ];
    let primary = Container::run(&[&common[..], &["--name", &first, image]].concat());
    let a = primary.address("5432");
    let url = |hosts: &str| {
        format!(
            "postgres://postgres:test@{hosts}/postgres?target_session_attrs=read-write&connect_timeout=3&sslmode=disable"
        )
    };
    let writable = dbx::Settings::parse(&url(&a), 1).unwrap().open().unwrap();
    let up = async |pool: &Pool| dbx::ping(pool, Duration::from_secs(1)).await;
    eventually("primary", async || up(&writable).await).await;
    migrate(&writable).await;
    primary.exec(&[
        "sh",
        "-c",
        "echo 'host replication all all scram-sha-256' >> \"$PGDATA/pg_hba.conf\"",
    ]);
    primary.exec(&["psql", "-qAtc", "SELECT pg_reload_conf()"]);
    let copy = format!(
        "pg_basebackup -d 'host={first} user=postgres password=test' -D \"$PGDATA\" -R -X stream && chmod 700 \"$PGDATA\" && exec postgres"
    );
    let start = [
        "--name",
        &second,
        "--user",
        "postgres",
        "--entrypoint",
        "sh",
        image,
        "-c",
        &copy,
    ];
    let standby = Container::run(&[&common[..], &start].concat());
    let b = standby.address("5432");
    let replica = dbx::Settings::parse(
        &format!("postgres://postgres:test@{b}/postgres?sslmode=disable"),
        1,
    );
    let replica = replica.unwrap().open().unwrap();
    eventually("standby", async || up(&replica).await).await;

    let standby_first = readonly(&url(&format!("{b},{a}")));
    let connection = standby_first.get().await.unwrap();
    let row = connection
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await
        .unwrap();
    assert!(!row.get::<_, bool>(0));

    let pool = readonly(&url(&format!("{a},{b}")));
    let client = Client::new(pool.clone(), DOWN, 120);
    assert_eq!(client.get("/api/overview?uncached").await.status, 200);
    standby.exec(&["psql", "-qAtc", "SELECT pg_promote()"]);
    primary.stop();
    assert_eq!(client.get("/api/overview?uncached").await.status, 200);
    assert!(up(&pool).await);
    standby.stop();
    assert_eq!(client.get("/api/overview?uncached").await.status, 503);
    assert!(!up(&pool).await);
}

struct Network(String);

impl Network {
    fn new(name: &str) -> Self {
        docker(&["network", "create", name]);
        Self(name.to_owned())
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        let arguments = ["network", "rm", "-f", &self.0];
        let _ = std::process::Command::new("docker")
            .args(arguments)
            .output();
    }
}

#[test]
fn rejects_invalid_environment() {
    let users = format!(
        "{}/users-{}",
        std::env::temp_dir().display(),
        std::process::id()
    );
    std::fs::write(&users, r#"{"operator":"password"}"#).unwrap();
    for (name, value, want) in [
        ("SITE_ID", "", "SITE_ID is required"),
        (
            "DASHBOARD_USERS_FILE",
            "",
            "DASHBOARD_USERS_FILE is required",
        ),
        (
            "DASHBOARD_USERS_FILE",
            "/missing",
            "DASHBOARD_USERS_FILE must contain",
        ),
        (
            "DASHBOARD_HMAC_SECRET",
            "",
            "DASHBOARD_HMAC_SECRET is required",
        ),
        ("INSTRUCTION_API_URL", "", "INSTRUCTION_API_URL is required"),
        (
            "INSTRUCTION_API_URL",
            "http://a/b",
            "INSTRUCTION_API_URL must be an HTTP(S) origin",
        ),
        ("ALLOCATION_STATE_MAX_AGE", "1", "invalid duration unit"),
        (
            "DASHBOARD_SESSION_KEY",
            "c2hvcnQ=",
            "DASHBOARD_SESSION_KEY must be 32 bytes in base64",
        ),
        ("DATABASE_URL", "", "DATABASE_URL is required"),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_operator-dashboard"))
            .env_clear()
            .envs([
                ("SITE_ID", "a"),
                ("INSTANCE_ID", "i"),
                ("DASHBOARD_USERS_FILE", &users),
            ])
            .envs([
                ("DASHBOARD_HMAC_SECRET", "s"),
                ("INSTRUCTION_API_URL", "http://a"),
            ])
            .env("DATABASE_URL", "postgres://a@127.0.0.1:1/a")
            .env(name, value)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.starts_with(want),
            "{name}: {error}"
        );
    }
    std::fs::remove_file(users).unwrap();
}

fn padded(size: usize) -> String {
    let draft = draft();
    let spaces = " ".repeat(size - draft.len());
    draft + &spaces
}

#[tokio::test]
async fn serves_registered_plant_locations() {
    let client = Client::submitting("http://127.0.0.1:1");
    let response = client.get("/api/sites").await;
    assert_eq!(response.status, 200);
    assert_eq!(
        response.body.trim(),
        r#"{"plant-a":{"name":"전남 해남","lat":34.57,"lon":126.6}}"#
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn map_resources_only_show_registered_load_and_storage_measurements() {
    let database = Database::migrated().await;
    database
        .execute(
            "INSERT INTO jammy.assets VALUES
                ('ess-map', 'tenant-1', 'ess', 20),
                ('dc-map', 'tenant-1', 'datacenter', 30),
                ('omitted', 'tenant-1', 'ess', 20),
                ('plant-map', 'tenant-1', 'solar', 10);
             INSERT INTO jammy.latest_state (routing_key, profile, primary_value, event_time) VALUES
                ('ess-map', 'ess', -5, now()),
                ('dc-map', 'datacenter', 10, now() - interval '2 minutes');",
        )
        .await;
    let ids = ["ess-map", "plant-map", "dc-map"].map(str::to_owned);
    let rows = operator_dashboard::queries::map_resources(&readonly(&database.url), 60.0, &ids)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (&*rows[0].asset_id, &*rows[0].profile),
        ("dc-map", "datacenter")
    );
    assert!(rows[0].current_power_kw.is_none());
    assert_eq!((&*rows[1].asset_id, &*rows[1].profile), ("ess-map", "ess"));
    let charge = serde_json::to_value(&rows[1]).unwrap();
    let power: f64 = charge["current_power_kw"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(power, -5.0);
}

fn browse(method: &str, path: &str, cookie: &str, origin: &str, body: &str) -> Request<Body> {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "example.com")
        .header("accept", "text/html,*/*;q=0.8")
        .header("cookie", cookie)
        .header("content-type", "application/x-www-form-urlencoded");
    if !origin.is_empty() {
        request = request.header("origin", origin);
    }
    request.body(Body::from(body.to_owned())).unwrap()
}

#[tokio::test]
async fn a_browser_signs_in_submits_and_signs_out() {
    let state = Upstream::default();
    *state.lock().unwrap() = (202, RECEIPT.into(), Vec::new());
    let upstream = Router::new().fallback(receive).with_state(state.clone());
    let client = Client::submitting(&listen(upstream).await);
    let origin = "http://example.com";
    let page = client.send(browse("GET", "/", "", "", "")).await;
    assert_eq!((page.status, page.header("location")), (303, "/login"));
    let form = client.send(browse("GET", "/login", "", "", "")).await;
    assert_eq!(
        (form.status, form.header("cache-control")),
        (200, "no-store")
    );
    assert!(form.body.contains("JAMMY 운영자 콘솔"));
    assert!(form.body.contains("href=\"http://portal.test/welcome\""));
    for (path, status) in [
        ("/static/shared.css", 200),
        ("/static/app.css", 200),
        ("/static/theme.js", 200),
        ("/static/login.js", 200),
        ("/static/favicon.svg", 200),
        ("/static/IBMPlexSansKR-Regular.woff2", 200),
        ("/static/app.js", 401),
        ("/static/index.html", 401),
        ("/static//app.js", 401),
        ("/static/missing.js", 401),
        ("/api/overview", 401),
    ] {
        let reply = client.send(browse("GET", path, "", "", "")).await;
        assert_eq!(reply.status, status, "{path}");
        assert_eq!(reply.header("www-authenticate"), "");
    }
    let mut fetched = request("GET", "/api/overview", "", "");
    let agent = "Mozilla/5.0 (Macintosh)".parse().unwrap();
    fetched.headers_mut().insert("user-agent", agent);
    let fetched = client.send(fetched).await;
    assert_eq!(
        (fetched.status, fetched.header("www-authenticate")),
        (401, "")
    );
    let sign_in = |origin, password| {
        let body = format!("username=operator&password={password}");
        client.send(browse("POST", "/login", "", origin, &body))
    };
    assert_eq!(sign_in("http://evil.test", "password").await.status, 403);
    assert_eq!(sign_in("", "password").await.status, 403);
    assert_eq!(sign_in(origin, "wrong").await.status, 401);
    let signed = sign_in(origin, "password").await;
    assert_eq!((signed.status, signed.header("location")), (303, "/"));
    let cookie = signed.header("set-cookie").split(';').next().unwrap();
    assert!(cookie.starts_with("jammy_operator_session="));
    let console = client.send(browse("GET", "/", cookie, "", "")).await;
    assert_eq!(
        (console.status, console.header("cache-control")),
        (200, "no-store")
    );
    let session = client
        .send(browse("GET", "/api/session", cookie, "", ""))
        .await;
    assert_eq!(session.json()["session"], true);
    for (origin, cookie, status) in [
        ("http://evil.test", cookie, 403),
        ("", cookie, 403),
        (origin, "", 401),
        (
            origin,
            "jammy_operator_session=b3BlcmF0b3I.9999999999.AAAA",
            401,
        ),
        (origin, &cookie.replace("operator", "portal"), 401),
    ] {
        let mut request = browse("POST", "/api/instructions", cookie, origin, &draft());
        let media = "application/json".parse().unwrap();
        request.headers_mut().insert("content-type", media);
        assert_eq!(client.send(request).await.status, status, "{origin}");
    }
    assert!(state.lock().unwrap().2.is_empty());
    let mut request = browse("POST", "/api/instructions", cookie, origin, &draft());
    let media = "application/json".parse().unwrap();
    request.headers_mut().insert("content-type", media);
    assert_eq!(client.send(request).await.body, RECEIPT);
    let out = client
        .send(browse("POST", "/logout", cookie, origin, ""))
        .await;
    let home = "http://portal.test/welcome";
    assert_eq!((out.status, out.header("location")), (303, home));
    assert!(out.header("set-cookie").contains("Max-Age=0"));
}

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use askama::Template;
use axum::Router;
use axum::body::to_bytes;
use axum::extract::{ConnectInfo, Request, State};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use chrono::{DateTime, DurationRound, NaiveDateTime, TimeDelta, Utc};
use futures::{StreamExt, stream};
use http::request::Parts;
use http::{HeaderMap, HeaderValue, StatusCode, header};
use jammy_common::basicauth;
use jammy_common::httpserver::method_label;
use jammy_common::login::{self, Accounts, Key, LOGIN, LOGOUT, Login, wants_html};
use jammy_common::obs::Metrics;
use jammy_common::problem::go_json;
use prometheus::HistogramVec;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use url::form_urlencoded;

use crate::history::{Cache, DEFAULT_MINUTES, History, MAX_MINUTES, Point};
use crate::live::Hub;
use crate::pages::{
    AccountPage, LoginHead, PlantsPage, PortalService, Problem, PublicProblem, ServicePage, Welcome,
};
use crate::report_page::{
    ArchivePage, ReportPage, SettlementReport, VirtualReport, valid_month, valid_version,
};
use crate::sites::{self, Sites};
use crate::source::{PublicStatus, Source};
use crate::status::{Status, StatusLabels};
use crate::view::{HomePage, Metering, MeteringPage};

const HISTORY_TIMEOUT: Duration = Duration::from_secs(4);
const HISTORY_READS: usize = 6;
const JSON: &str = "application/json";
const HTML: &str = "text/html; charset=utf-8";
const FILES: [(&str, &str, &[u8]); 7] = [
    (
        "/fonts/IBMPlexSansKR-Regular.woff2",
        "font/woff2",
        include_bytes!("../static/IBMPlexSansKR-Regular.woff2"),
    ),
    (
        "/fonts/IBMPlexSansKR-SemiBold.woff2",
        "font/woff2",
        include_bytes!("../static/IBMPlexSansKR-SemiBold.woff2"),
    ),
    (
        "/fonts/IBMPlexSansKR-Bold.woff2",
        "font/woff2",
        include_bytes!("../static/IBMPlexSansKR-Bold.woff2"),
    ),
    (
        "/fonts/IBMPlexSansKR-LICENSE.txt",
        "text/plain; charset=utf-8",
        include_bytes!("../static/IBMPlexSansKR-LICENSE.txt"),
    ),
    (
        "/assets/vpp-energy-hero.jpg",
        "image/jpeg",
        include_bytes!("../static/vpp-energy-hero.jpg"),
    ),
    (
        "/assets/vpp-energy-campus.jpg",
        "image/jpeg",
        include_bytes!("../static/vpp-energy-campus.jpg"),
    ),
    (
        "/assets/vpp-reference-panels.jpg",
        "image/jpeg",
        include_bytes!("../static/vpp-reference-panels.jpg"),
    ),
];
const ROUTES: &[&str] = &[
    "/",
    LOGIN,
    LOGOUT,
    "/healthz",
    "/status",
    "/history",
    "/now",
    "/public/status",
    "/welcome",
    "/service-status",
    "/notices",
    "/service",
    "/account",
    "/plants",
    "/reports",
    "/reports/archive",
    "/reports.csv",
    "/reports/latest",
];

#[derive(Default, Deserialize)]
#[serde(default)]
pub struct Account {
    pub tenant_id: String,
    pub password: String,
}

pub struct Portal {
    pub users: HashMap<String, Account>,
    pub session_key: Key,
    pub source: Arc<dyn Source>,
    pub status_bucket: String,
    pub status_prefix: String,
    pub report_bucket: String,
    pub report_prefix: String,
    pub public_status: Option<Arc<dyn PublicStatus>>,
    pub live: Option<Arc<Hub>>,
    pub sites: Sites,
    pub operator_console: String,
    pub now: fn() -> DateTime<Utc>,
    pub history: Cache,
}

#[derive(Deserialize)]
struct Report<'a> {
    #[serde(default)]
    tenant_id: String,
    #[serde(borrow)]
    report: Option<&'a RawValue>,
}

impl Accounts for Portal {
    fn password(&self, name: &str) -> Option<&str> {
        self.users
            .get(name)
            .map(|account| account.password.as_str())
    }
}

pub struct Service {
    portal: Portal,
    login: Login,
}

impl std::ops::Deref for Service {
    type Target = Portal;

    fn deref(&self) -> &Portal {
        &self.portal
    }
}

type Shared = State<Arc<Service>>;

pub(crate) fn text(status: StatusCode, message: &str) -> Response {
    (status, format!("{message}\n")).into_response()
}

fn html(page: &impl Template) -> Response {
    match page.render() {
        Ok(body) => ([(header::CONTENT_TYPE, HTML)], body).into_response(),
        Err(error) => {
            tracing::error!(error = %error, "portal template failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

fn json<T: Serialize>(value: &T) -> Response {
    ([(header::CONTENT_TYPE, JSON)], go_json(value) + "\n").into_response()
}

fn parameter(parts: &Parts, name: &str) -> String {
    form_urlencoded::parse(parts.uri.query().unwrap_or_default().as_bytes())
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
        .unwrap_or_default()
}

fn is_minute(text: &str) -> bool {
    text.len() == 12
        && text.bytes().all(|byte| byte.is_ascii_digit())
        && NaiveDateTime::parse_from_str(text, "%Y%m%d%H%M").is_ok()
}

fn read_failed(tenant: &str, key: &str, error: &anyhow::Error) {
    tracing::warn!(
        tenant,
        key,
        error = format!("{error:#}"),
        "portal read failed"
    );
}

fn unavailable() -> Response {
    text(StatusCode::BAD_GATEWAY, "계량 정보를 조회할 수 없습니다.")
}

impl Portal {
    pub fn router(self, metrics: &Metrics) -> Result<Router> {
        let status = self.public_status.is_some();
        let site = login::Site {
            title: "JAMMY 사업자 포털",
            cookie: "jammy_portal_session",
            head: LoginHead.render()?,
            home: "/welcome".into(),
        };
        let portal = Arc::new(Service {
            login: Login::new(site, self.session_key),
            portal: self,
        });
        let mut private = Router::new()
            .route("/", get(home))
            .route("/status", get(metering))
            .route("/history", get(history))
            .route("/account", get(account))
            .route("/service", get(service))
            .route("/plants", get(plants))
            .route("/reports", get(report_page))
            .route("/reports/archive", get(report_archive))
            .route("/reports.csv", get(report_csv))
            .route("/reports/latest", get(report));
        if portal.live.is_some() {
            private = private
                .route("/events", get(events))
                .route("/now", get(now));
        }
        let private = private.route_layer(from_fn_with_state(portal.clone(), authenticate));
        let mut router = private
            .route("/healthz", get(StatusCode::OK))
            .route("/welcome", get(welcome))
            .route(LOGIN, any(sign_in))
            .route(LOGOUT, any(sign_in))
            .route(
                "/service-status",
                get(|State(portal): Shared| status_page(portal, false)),
            )
            .route(
                "/notices",
                get(|State(portal): Shared| status_page(portal, true)),
            );
        for (path, media, data) in FILES {
            let headers = [
                (header::CONTENT_TYPE, media),
                (header::CACHE_CONTROL, "public, max-age=86400"),
            ];
            router = router.route(path, get(move || async move { (headers, data) }));
        }
        if status {
            router = router.route("/public/status", get(public_status));
        }
        Ok(router
            .fallback(not_found)
            .layer(from_fn_with_state(metrics.http_duration()?, measure))
            .with_state(portal))
    }

    async fn metering(&self, tenant: &str, key: &str) -> Result<Option<Metering>> {
        let read = async {
            let read = self.source.read(&self.status_bucket, key);
            let data = tokio::time::timeout(self.source.patience(), read)
                .await
                .context("metering read timed out")??;
            let Some(data) = data else {
                return Ok(None);
            };
            let view: Metering = serde_json::from_slice(&data)?;
            if view.tenant_id != tenant {
                bail!("metering tenant does not match authenticated tenant");
            }
            Ok(Some(view))
        };
        read.await
            .inspect_err(|error| read_failed(tenant, key, error))
    }

    async fn point(&self, tenant: &str, minute: DateTime<Utc>) -> Result<Option<Arc<Point>>> {
        let name = minute.format("%Y%m%d%H%M");
        let key = format!("{}{tenant}/1m/{name}.json", self.status_prefix);
        if let Some(point) = self.history.get(&key, (self.now)()) {
            return Ok(Some(point));
        }
        let Some(view) = self.metering(tenant, &key).await? else {
            return Ok(None);
        };
        if DateTime::parse_from_rfc3339(&view.minute).ok() != Some(minute.fixed_offset()) {
            let error = anyhow!("metering minute does not match history object key");
            read_failed(tenant, &key, &error);
            return Err(error);
        }
        let point = Arc::new(Point {
            minute: minute.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            total_kw: view.total_kw(),
        });
        self.history.put(key, (self.now)(), &point);
        Ok(Some(point))
    }
}

impl Service {
    fn viewer(&self, parts: &Parts) -> Option<Viewer> {
        let Some(user) = self.login.user(&parts.headers, &self.portal) else {
            if let Some((name, _)) = basicauth::credentials(&parts.headers) {
                let peer = parts.extensions.get::<ConnectInfo<SocketAddr>>();
                let known = self.users.contains_key(&name);
                tracing::warn!(
                    remote_addr = peer.map(|ConnectInfo(peer)| peer.to_string()),
                    user_known = known,
                    user = known.then_some(name),
                    "portal login failed"
                );
            }
            return None;
        };
        Some(Viewer {
            tenant: self.users.get(&user.name)?.tenant_id.clone(),
            name: user.name,
            session: user.session,
        })
    }
}

async fn measure(State(duration): State<HistogramVec>, request: Request, next: Next) -> Response {
    let path = request.uri().path();
    if path == "/events" {
        return next.run(request).await;
    }
    let started = Instant::now();
    let method = request.method().clone();
    let route = ROUTES.iter().copied().find(|route| *route == path);
    let response = next.run(request).await;
    duration
        .with_label_values(&[
            method_label(&method),
            route.unwrap_or("unmatched"),
            response.status().as_str(),
        ])
        .observe(started.elapsed().as_secs_f64());
    response
}

fn secure(headers: &mut HeaderMap, cache: &'static str) {
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
}

#[derive(Clone, Default)]
pub(crate) struct Viewer {
    pub tenant: String,
    pub name: String,
    pub session: bool,
}

async fn problem_page(response: Response, path: &str, viewer: &Viewer, console: &str) -> Response {
    let status = response.status();
    let media = response.headers().get(header::CONTENT_TYPE);
    let plain = media.is_some_and(|value| value.as_bytes().starts_with(b"text/plain"));
    if !plain || !(status.is_client_error() || status.is_server_error()) {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let body = to_bytes(body, 4096).await.unwrap_or_default();
    let body = String::from_utf8_lossy(&body);
    let (title, message) = match (status, path) {
        (StatusCode::UNAUTHORIZED, _) => (
            "로그인이 필요합니다",
            "사업자 포털 계정으로 로그인해 주세요.",
        ),
        (StatusCode::NOT_FOUND, "/plants") => ("발전소를 찾을 수 없습니다", body.trim()),
        (StatusCode::NOT_FOUND, path) if !ROUTES.contains(&path) => (
            "화면을 찾을 수 없습니다",
            "주소가 바뀌었거나 없는 화면입니다.",
        ),
        (StatusCode::NOT_FOUND, _) => ("자료가 없습니다", body.trim()),
        (StatusCode::BAD_REQUEST, _) => ("주소를 확인해 주세요", body.trim()),
        _ => ("화면을 열 수 없습니다", body.trim()),
    };
    let (page, back) = match path {
        "/plants" => ("plants", ("/plants", "발전소 목록")),
        path if path.starts_with("/reports") => ("reports", ("/reports", "정산 리포트")),
        _ => ("", ("/", "대시보드")),
    };
    let page = if viewer.tenant.is_empty() {
        html(&PublicProblem {
            title,
            message,
            login: status == StatusCode::UNAUTHORIZED,
        })
    } else {
        html(&Problem {
            title,
            message,
            page,
            back,
            viewer,
            console,
        })
    };
    parts.headers.remove(header::CONTENT_LENGTH);
    parts
        .headers
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(HTML));
    Response::from_parts(parts, page.into_body())
}

async fn not_found(State(portal): Shared, parts: Parts) -> Response {
    let mut response = text(StatusCode::NOT_FOUND, "404 page not found");
    if wants_html(&parts.headers) {
        let viewer = portal.viewer(&parts).unwrap_or_default();
        let path = parts.uri.path();
        response = problem_page(response, path, &viewer, &portal.operator_console).await;
        secure(response.headers_mut(), "private, no-store");
    }
    response
}

async fn sign_in(State(portal): Shared, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    portal.login.handle(&parts, body, &portal.portal).await
}

async fn authenticate(State(portal): Shared, request: Request, next: Next) -> Response {
    let (mut parts, body) = request.into_parts();
    let page = wants_html(&parts.headers).then(|| parts.uri.path().to_owned());
    let browser = login::is_browser(&parts.headers);
    let viewer = portal.viewer(&parts);
    if viewer.is_none() && login::is_visit(&parts) {
        let mut response = match parts.uri.path() {
            "/" => welcome(State(portal)).await,
            _ => login::visit(&parts),
        };
        secure(response.headers_mut(), "private, no-store");
        return response;
    }
    let mut response = if let Some(viewer) = viewer.clone() {
        parts.extensions.insert(viewer);
        next.run(Request::from_parts(parts, body)).await
    } else {
        let mut response = text(StatusCode::UNAUTHORIZED, "로그인이 필요합니다.");
        if !browser {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                HeaderValue::from_static(r#"Basic realm="jammy-portal", charset="UTF-8""#),
            );
        }
        response
    };
    if let Some(path) = page {
        let viewer = viewer.unwrap_or_default();
        response = problem_page(response, &path, &viewer, &portal.operator_console).await;
    }
    secure(response.headers_mut(), "private, no-store");
    response
}

type User = axum::Extension<Viewer>;

async fn welcome(State(portal): Shared) -> Response {
    html(&Welcome {
        console: &portal.operator_console,
    })
}

async fn service(State(portal): Shared, viewer: User) -> Response {
    html(&PortalService {
        status: status_labels(&portal).await,
        viewer: &viewer,
        console: &portal.operator_console,
    })
}

async fn account(State(portal): Shared, viewer: User) -> Response {
    html(&AccountPage {
        viewer: &viewer,
        console: &portal.operator_console,
    })
}

async fn plants(State(portal): Shared, viewer: User, parts: Parts) -> Response {
    let tenant = &viewer.tenant;
    let key = format!("{}{tenant}/latest.json", portal.status_prefix);
    let data = portal.metering(tenant, &key).await;
    let message = match &data {
        Ok(Some(view)) if !view.assets.is_empty() => "",
        Ok(_) => "표시할 계량이 없습니다.",
        Err(_) => "계량 정보를 조회할 수 없습니다. 잠시 후 다시 시도해 주세요.",
    };
    let read_failed = data.is_err();
    let view = data
        .ok()
        .flatten()
        .unwrap_or_else(|| Metering::empty(tenant));
    let requested = parameter(&parts, "asset");
    let selected = view.assets.iter().find(|asset| asset.asset_id == requested);
    let mut response = if !requested.is_empty() && selected.is_none() {
        let (code, message) = if read_failed {
            (StatusCode::BAD_GATEWAY, message)
        } else {
            (
                StatusCode::NOT_FOUND,
                "이 사업자의 최근 계량에서 설비를 찾을 수 없습니다.",
            )
        };
        text(code, message)
    } else {
        html(&PlantsPage {
            view: &view,
            viewer: &viewer,
            map: sites::place(&view, &portal.sites),
            selected,
            site: selected.and_then(|asset| portal.sites.get(&asset.asset_id)),
            message,
            console: &portal.operator_console,
        })
    };
    if read_failed && response.status() == StatusCode::OK {
        *response.status_mut() = StatusCode::BAD_GATEWAY;
    }
    response
}

async fn home(State(portal): Shared, viewer: User, parts: Parts) -> Response {
    let tenant = &viewer.tenant;
    let minute = parameter(&parts, "minute");
    if !minute.is_empty() && !is_minute(&minute) {
        let message = "집계 시각 형식이 올바르지 않습니다.";
        return text(StatusCode::BAD_REQUEST, message);
    }
    let name = if minute.is_empty() {
        "latest".to_owned()
    } else {
        format!("1m/{minute}")
    };
    let key = format!("{}{tenant}/{name}.json", portal.status_prefix);
    let result = portal.metering(tenant, &key).await;
    if result.is_err() && !minute.is_empty() {
        return unavailable();
    }
    let unavailable = result.is_err();
    let view = result
        .ok()
        .flatten()
        .unwrap_or_else(|| Metering::empty(tenant));
    let metering_state =
        (minute.is_empty() && portal.public_status.is_none() && portal.live.is_none()).then(|| {
            if unavailable {
                ("unavailable", "계량 조회 불가", false)
            } else {
                view.metering_state((portal.now)())
            }
        });
    html(&HomePage {
        map: sites::place(&view, &portal.sites),
        view: &view,
        session: viewer.session,
        reports: !portal.report_prefix.is_empty(),
        status_card: portal.public_status.is_some(),
        refresh: minute.is_empty(),
        live: portal.live.is_some() && minute.is_empty(),
        unavailable,
        console: &portal.operator_console,
        metering_state,
    })
}

async fn metering(State(portal): Shared, viewer: User) -> Response {
    let tenant = &viewer.tenant;
    let key = format!("{}{tenant}/latest.json", portal.status_prefix);
    match portal.metering(tenant, &key).await {
        Ok(Some(view)) => html(&MeteringPage {
            map: sites::place(&view, &portal.sites),
            metering_state: (portal.public_status.is_none() && portal.live.is_none())
                .then(|| view.metering_state((portal.now)())),
            view: &view,
        }),
        Ok(None) => text(StatusCode::NOT_FOUND, "표시할 계량이 없습니다."),
        Err(_) => unavailable(),
    }
}

async fn history(State(portal): Shared, viewer: User, parts: Parts) -> Response {
    let tenant = &viewer.tenant;
    let minutes = match parameter(&parts, "minutes").as_str() {
        "" => DEFAULT_MINUTES,
        text => text.parse().unwrap_or_default(),
    };
    if !(1..=MAX_MINUTES).contains(&minutes) {
        let message = "minutes는 1에서 60 사이여야 합니다.";
        return text(StatusCode::BAD_REQUEST, message);
    }
    let now = (portal.now)();
    let current = now.duration_trunc(TimeDelta::minutes(1)).unwrap_or(now);
    let deadline = tokio::time::Instant::now() + HISTORY_TIMEOUT;
    let mut points: Vec<_> = stream::iter((1..=minutes).rev())
        .map(|age| {
            let minute = current - TimeDelta::minutes(age);
            tokio::time::timeout_at(deadline, portal.point(tenant, minute))
        })
        .buffered(HISTORY_READS)
        .collect()
        .await;
    points.pop_if(|newest| matches!(newest, Ok(Ok(None))));
    let total = points.len();
    let points: Vec<_> = points
        .into_iter()
        .filter_map(|point| point.ok()?.ok()?)
        .collect();
    json(&History {
        tenant_id: tenant,
        missing: total - points.len(),
        points: points.iter().map(Arc::as_ref).collect(),
    })
}

async fn events(State(portal): Shared, viewer: User, parts: Parts) -> Response {
    let Some(live) = &portal.live else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let last = parts.headers.get("last-event-id");
    let layout = last
        .and_then(|id| id.to_str().ok())
        .filter(|id| !id.is_empty())
        .map_or_else(|| parameter(&parts, "layout"), str::to_owned);
    live.events(&viewer.tenant, layout)
}

async fn now(State(portal): Shared, viewer: User, parts: Parts) -> Response {
    let Some(live) = &portal.live else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let (layout, have) = (parameter(&parts, "layout"), parameter(&parts, "have"));
    live.now(&viewer.tenant, &layout, &have, &parts.headers)
}

async fn report(State(portal): Shared, viewer: User, parts: Parts) -> Response {
    let selection = match report_selection(&parts) {
        Ok(selection) => selection,
        Err(error) => return error.into_response(),
    };
    match read_report(&portal, &viewer.tenant, &selection).await {
        Ok(report) => ([(header::CONTENT_TYPE, JSON)], report).into_response(),
        Err((code, message)) => text(code, message),
    }
}

async fn report_page(State(portal): Shared, viewer: User, parts: Parts) -> Response {
    let selection = match report_selection(&parts) {
        Ok(selection) => selection,
        Err(error) => return error.into_response(),
    };
    let (mut code, report, message, has_raw) =
        match read_report(&portal, &viewer.tenant, &selection).await {
            Ok(raw) => (
                StatusCode::OK,
                serde_json::from_str::<SettlementReport>(&raw)
                    .ok()
                    .filter(|r| r.schema_version == 1),
                "표로 표시할 수 없는 형식입니다. 리포트 원본에서 확인할 수 있습니다.",
                true,
            ),
            Err((code, message)) => (code, None, message, false),
        };
    let virtual_report = if selection.0.is_empty() && viewer.tenant == "tenant-test" {
        read_report_object(&portal, &viewer.tenant, "virtual-results.json")
            .await
            .ok()
            .and_then(|raw| serde_json::from_str::<VirtualReport>(&raw).ok())
            .filter(VirtualReport::valid)
    } else {
        None
    };
    if virtual_report.is_some() && code == StatusCode::NOT_FOUND {
        code = StatusCode::OK;
    }
    let mut response = html(&ReportPage {
        report,
        virtual_report,
        message,
        has_raw,
        month: &selection.0,
        version: &selection.1,
        viewer: &viewer,
        console: &portal.operator_console,
    });
    if response.status() == StatusCode::OK {
        *response.status_mut() = code;
    }
    response
}

fn report_selection(parts: &Parts) -> Result<(String, String), (StatusCode, &'static str)> {
    let month = parameter(parts, "month");
    let version = parameter(parts, "version");
    if (month.is_empty() && version.is_empty()) || (valid_month(&month) && valid_version(&version))
    {
        return Ok((month, version));
    }
    Err((
        StatusCode::BAD_REQUEST,
        "정산 월 또는 버전이 올바르지 않습니다.",
    ))
}

async fn report_archive(State(portal): Shared, viewer: User, parts: Parts) -> Response {
    let mut month = parameter(&parts, "month");
    if month.is_empty() {
        month = crate::report_page::current_month((portal.now)());
    }
    if !valid_month(&month) {
        return text(StatusCode::BAD_REQUEST, "정산 월이 올바르지 않습니다.");
    }
    let mut page = ArchivePage {
        viewer: &viewer,
        console: &portal.operator_console,
        month,
        versions: Vec::new(),
        truncated: false,
        message: "",
    };
    let code = if portal.report_prefix.is_empty() {
        page.message = "정산 리포트 저장소가 연결되지 않았습니다.";
        StatusCode::NOT_FOUND
    } else {
        let prefix = format!("{}{}/{}/", portal.report_prefix, viewer.tenant, page.month);
        match portal
            .source
            .list_report_objects(&portal.report_bucket, &prefix)
            .await
        {
            Ok((keys, truncated)) => {
                page.versions = keys
                    .iter()
                    .filter_map(|key| {
                        let version = key.strip_prefix(&prefix)?.strip_suffix(".json")?;
                        valid_version(version).then(|| version.to_owned())
                    })
                    .collect();
                page.truncated = truncated;
                StatusCode::OK
            }
            Err(error) => {
                read_failed(&viewer.tenant, &prefix, &error);
                page.message =
                    "월별 보관 목록을 조회할 수 없습니다. 최신 리포트는 별도로 열 수 있습니다.";
                StatusCode::BAD_GATEWAY
            }
        }
    };
    let mut response = html(&page);
    if response.status() == StatusCode::OK {
        *response.status_mut() = code;
    }
    response
}

async fn report_csv(State(portal): Shared, viewer: User, parts: Parts) -> Response {
    let selection = match report_selection(&parts) {
        Ok(selection) => selection,
        Err(error) => return error.into_response(),
    };
    let raw = match read_report(&portal, &viewer.tenant, &selection).await {
        Ok(raw) => raw,
        Err((code, message)) => return text(code, message),
    };
    match serde_json::from_str::<SettlementReport>(&raw) {
        Ok(report) if report.schema_version == 1 => (
            [
                (header::CONTENT_TYPE, "text/csv; charset=utf-8"),
                (
                    header::CONTENT_DISPOSITION,
                    "attachment; filename=jammy-settlement.csv",
                ),
            ],
            report.csv(),
        )
            .into_response(),
        _ => text(
            StatusCode::UNPROCESSABLE_ENTITY,
            "CSV로 내보낼 수 없는 리포트 형식입니다.",
        ),
    }
}

async fn read_report(
    portal: &Portal,
    tenant: &str,
    selection: &(String, String),
) -> Result<String, (StatusCode, &'static str)> {
    let (month, version) = selection;
    let suffix = if month.is_empty() {
        "latest.json".into()
    } else {
        format!("{month}/{version}.json")
    };
    read_report_object(portal, tenant, &suffix).await
}

async fn read_report_object(
    portal: &Portal,
    tenant: &str,
    suffix: &str,
) -> Result<String, (StatusCode, &'static str)> {
    if portal.report_prefix.is_empty() {
        let message = "B1 확정 리포트 연동 대기 중입니다.";
        return Err((StatusCode::NOT_FOUND, message));
    }
    let key = format!("{}{tenant}/{suffix}", portal.report_prefix);
    let data = match portal.source.read(&portal.report_bucket, &key).await {
        Ok(None) => {
            let message = "게시된 확정 리포트가 없습니다.";
            return Err((StatusCode::NOT_FOUND, message));
        }
        Ok(Some(data)) => Ok(data),
        Err(error) => Err(error),
    };
    let report = data.and_then(|data| {
        serde_json::from_slice::<Report<'_>>(&data)
            .ok()
            .filter(|document| document.tenant_id == tenant)
            .and_then(|document| document.report)
            .map(|report| report.get().to_owned())
            .context("object is not valid JSON or belongs to another tenant")
    });
    match report {
        Ok(report) => Ok(report),
        Err(error) => {
            read_failed(tenant, &key, &error);
            let message = "확정 리포트를 조회할 수 없습니다.";
            Err((StatusCode::BAD_GATEWAY, message))
        }
    }
}

async fn status_snapshot(portal: &Portal) -> Result<Status> {
    let status = match &portal.public_status {
        Some(upstream) => upstream.fetch().await,
        None => Err(anyhow!("public status is not configured")),
    };
    status.and_then(|raw| Status::parse(&raw, (portal.now)()))
}

async fn status_labels(portal: &Portal) -> StatusLabels {
    let status = status_snapshot(portal).await;
    status.map(|snapshot| snapshot.labels()).unwrap_or_default()
}

async fn status_page(portal: Arc<Service>, notices: bool) -> Response {
    let status = status_labels(&portal).await;
    let mut response = html(&ServicePage { status, notices });
    secure(response.headers_mut(), "no-store");
    response
}

async fn public_status(State(portal): Shared) -> Response {
    let mut response = match status_snapshot(&portal).await {
        Ok(status) => json(&status),
        Err(error) => {
            tracing::warn!(error = format!("{error:#}"), "public status unavailable");
            let body = r#"{"error":"public status unavailable"}"#;
            let headers = [(header::CONTENT_TYPE, JSON)];
            (StatusCode::SERVICE_UNAVAILABLE, headers, body).into_response()
        }
    };
    secure(response.headers_mut(), "no-store");
    response
}

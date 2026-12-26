use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use http::request::Parts;
use http::{HeaderValue, Method, StatusCode, header};
use jammy_common::basicauth;
use jammy_common::httpserver::{decode_path, method_label};
use jammy_common::login::{self, LOGIN, LOGOUT, Login};
use jammy_common::obs::Metrics;
use jammy_common::problem::go_json;
use jammy_common::timefmt::rfc3339;
use prometheus::HistogramVec;
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::cache::Cache;
use crate::flex::Flex;
use crate::lineage::{Catalog, settlement_digest};
use crate::queries::{self, StoredInstruction};
use crate::query;
use crate::settings::Settings;
use crate::submit::{Basis, Proxy, Stored, host};

pub const PROBLEM: &str = "application/problem+json";
const QUERY_TIMEOUT: Duration = Duration::from_secs(5);
const CACHE_TTL: Duration = Duration::from_secs(1);
const TREND_CACHE_TTL: Duration = Duration::from_secs(30);
const PAGES: [&str; 17] = [
    "/",
    LOGIN,
    LOGOUT,
    "/api/overview",
    "/api/instructions",
    "/api/ranking",
    "/api/anomalies",
    "/api/trend",
    "/api/sites",
    "/api/map-resources",
    "/api/session",
    "/api/system",
    "/api/audit",
    "/settlement-lineage",
    "/api/settlement-lineage",
    "/flex-schedules",
    "/api/flex-schedules",
];
const PREFIXES: [&str; 3] = ["/static/", "/api/instructions/", "/api/plants/"];
const PRIVATE_ASSETS: [&str; 6] = [
    "index.html",
    "app.js",
    "settlement-lineage.html",
    "settlement-lineage.js",
    "flex-schedules.html",
    "flex-schedules.js",
];
const LOGIN_HEAD: &str = r#"<link rel="icon" href="/static/favicon.svg" type="image/svg+xml">
<link rel="stylesheet" href="/static/shared.css">
<link rel="stylesheet" href="/static/app.css">
<script src="/static/theme.js"></script>
<script src="/static/login.js" defer></script>"#;

struct Asset {
    name: &'static str,
    media: &'static str,
    data: &'static [u8],
}

const ASSETS: [Asset; 16] = [
    Asset {
        name: "index.html",
        media: "text/html; charset=utf-8",
        data: include_bytes!("../static/index.html"),
    },
    Asset {
        name: "shared.css",
        media: "text/css; charset=utf-8",
        data: include_bytes!("../static/shared.css"),
    },
    Asset {
        name: "settlement-lineage.html",
        media: "text/html; charset=utf-8",
        data: include_bytes!("../static/settlement-lineage.html"),
    },
    Asset {
        name: "settlement-lineage.js",
        media: "text/javascript; charset=utf-8",
        data: include_bytes!("../static/settlement-lineage.js"),
    },
    Asset {
        name: "flex-schedules.html",
        media: "text/html; charset=utf-8",
        data: include_bytes!("../static/flex-schedules.html"),
    },
    Asset {
        name: "flex-schedules.js",
        media: "text/javascript; charset=utf-8",
        data: include_bytes!("../static/flex-schedules.js"),
    },
    Asset {
        name: "app.css",
        media: "text/css; charset=utf-8",
        data: include_bytes!("../static/app.css"),
    },
    Asset {
        name: "app.js",
        media: "text/javascript; charset=utf-8",
        data: include_bytes!("../static/app.js"),
    },
    Asset {
        name: "favicon.svg",
        media: "image/svg+xml",
        data: include_bytes!("../static/favicon.svg"),
    },
    Asset {
        name: "korea.svg",
        media: "image/svg+xml",
        data: include_bytes!("../static/korea.svg"),
    },
    Asset {
        name: "login.js",
        media: "text/javascript; charset=utf-8",
        data: include_bytes!("../static/login.js"),
    },
    Asset {
        name: "theme.js",
        media: "text/javascript; charset=utf-8",
        data: include_bytes!("../static/theme.js"),
    },
    Asset {
        name: "IBMPlexSansKR-Regular.woff2",
        media: "font/woff2",
        data: include_bytes!("../static/IBMPlexSansKR-Regular.woff2"),
    },
    Asset {
        name: "IBMPlexSansKR-SemiBold.woff2",
        media: "font/woff2",
        data: include_bytes!("../static/IBMPlexSansKR-SemiBold.woff2"),
    },
    Asset {
        name: "IBMPlexSansKR-Bold.woff2",
        media: "font/woff2",
        data: include_bytes!("../static/IBMPlexSansKR-Bold.woff2"),
    },
    Asset {
        name: "IBMPlexSansKR-LICENSE.txt",
        media: "text/plain; charset=utf-8",
        data: include_bytes!("../static/IBMPlexSansKR-LICENSE.txt"),
    },
];

struct Inner {
    cache: Cache<Page>,
    pool: Pool,
    settings: Settings,
    login: Login,
    proxy: Proxy,
    catalog: Option<Catalog>,
    flex: Option<Flex>,
    duration: HistogramVec,
}

#[derive(Clone)]
pub struct App(Arc<Inner>);

pub fn json_response<T: Serialize>(status: u16, media: &'static str, body: &T) -> Response {
    let status = StatusCode::from_u16(status).expect("valid status");
    (status, [(header::CONTENT_TYPE, media)], go_json(body)).into_response()
}

pub fn problem(status: u16, code: &str, title: &str, detail: Option<&str>) -> Response {
    let mut body = json!({
        "type": format!("https://jammy.dev/problems/{code}"),
        "title": title,
        "status": status,
    });
    if let Some(detail) = detail {
        body["detail"] = json!(detail);
    }
    json_response(status, PROBLEM, &body)
}

fn detail(status: u16, message: &str) -> Response {
    let code = match status {
        400 => "bad_request",
        401 => "unauthorized",
        404 => "not_found",
        405 => "method_not_allowed",
        500 => "internal_error",
        _ => "database_unavailable",
    };
    problem(status, code, message, Some(message))
}

fn failed(route: &str, error: &anyhow::Error) -> Response {
    if error.is::<StoredInstruction>() {
        tracing::error!(error = %error, "query failed");
        return detail(500, "Internal Server Error");
    }
    tracing::warn!(route, error = format!("{error:#}"), "query failed");
    detail(503, "Database unavailable")
}

pub fn query_response<T: Serialize>(route: &str, result: Result<Option<T>>) -> Response {
    match result {
        Ok(Some(data)) => json_response(200, "application/json", &data),
        Ok(None) => detail(404, "Resource not found"),
        Err(error) => failed(route, &error),
    }
}

struct Page {
    body: String,
    as_of: Option<DateTime<Utc>>,
}

impl Page {
    fn new<T: Serialize>(data: &T, as_of: Option<DateTime<Utc>>) -> Self {
        Self {
            body: go_json(data),
            as_of,
        }
    }

    fn response(&self) -> Response {
        let media = [(header::CONTENT_TYPE, "application/json")];
        let mut response = (media, self.body.clone()).into_response();
        if let Some(as_of) = &self.as_of {
            let value = HeaderValue::try_from(rfc3339(as_of)).expect("ascii timestamp");
            response.headers_mut().insert("x-jammy-as-of", value);
        }
        response
    }
}

async fn answer<T: Serialize>(
    route: &str,
    query: impl Future<Output = Result<Option<T>>>,
) -> Response {
    let result = tokio::time::timeout(QUERY_TIMEOUT, query).await;
    query_response(route, result.context("query timed out").flatten())
}

fn route(path: &str) -> Option<&'static str> {
    let page = PAGES.into_iter().find(|page| *page == path);
    page.or_else(|| {
        PREFIXES
            .into_iter()
            .find(|prefix| path.starts_with(*prefix))
    })
}

fn redirect(parts: &Parts, path: &str) -> Option<Response> {
    let alternate = match path.strip_suffix('/') {
        Some(_) => path.trim_end_matches('/').to_owned(),
        None => format!("{path}/"),
    };
    route(&alternate)?;
    let host = host(parts).unwrap_or_default();
    let query = parts.uri.query().filter(|query| !query.is_empty());
    let query = query.map(|query| format!("?{query}")).unwrap_or_default();
    let location = format!("http://{host}{alternate}{query}");
    let headers = [(header::LOCATION, location)];
    Some((StatusCode::TEMPORARY_REDIRECT, headers).into_response())
}

fn not_allowed(allow: bool) -> Response {
    let mut response = detail(405, "Method Not Allowed");
    if allow {
        response
            .headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET"));
    }
    response
}

fn asset(parts: &Parts, name: &str) -> Response {
    let Some(asset) = ASSETS.iter().find(|asset| asset.name == name) else {
        return detail(404, "Not Found");
    };
    let tag = format!("\"{}\"", hex::encode(Sha256::digest(asset.data)));
    let known = parts
        .headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .map(|item| item.trim().trim_start_matches("W/"))
                .any(|item| item == tag || item == "*")
        });
    if known {
        return (StatusCode::NOT_MODIFIED, [(header::ETAG, tag)]).into_response();
    }
    let headers = [
        (header::CONTENT_TYPE, asset.media.to_owned()),
        (header::ETAG, tag),
    ];
    (headers, asset.data).into_response()
}

impl App {
    pub fn new(pool: Pool, settings: Settings, metrics: &Metrics) -> Result<Self> {
        let basis = Stored {
            pool: pool.clone(),
            max_age: settings.state_max_age,
        };
        Self::with_basis(pool, settings, metrics, Box::new(basis))
    }

    pub fn with_basis(
        pool: Pool,
        mut settings: Settings,
        metrics: &Metrics,
        basis: Box<dyn Basis>,
    ) -> Result<Self> {
        let secret = settings.secret.clone();
        let proxy = Proxy::new(&settings.upstream, secret, settings.state_max_age, basis)?;
        let home = match settings.business_portal.as_str() {
            "" => String::new(),
            portal => format!("{portal}/welcome"),
        };
        let site = login::Site {
            title: "JAMMY 운영자 콘솔",
            cookie: "jammy_operator_session",
            head: LOGIN_HEAD.into(),
            home,
        };
        let login = Login::new(site, settings.session_key);
        let catalog = settings
            .settlement_lineage
            .take()
            .map(Catalog::new)
            .transpose()?;
        let flex = settings.flex_schedules.take().map(Flex::new).transpose()?;
        Ok(Self(Arc::new(Inner {
            cache: Cache::default(),
            pool,
            settings,
            login,
            proxy,
            catalog,
            flex,
            duration: metrics.http_duration()?,
        })))
    }

    pub fn router(&self) -> Router {
        Router::new().fallback(handle).with_state(self.clone())
    }
}

async fn handle(State(App(app)): State<App>, request: Request) -> Response {
    let started = Instant::now();
    let method = request.method().clone();
    let (parts, body) = request.into_parts();
    let path =
        decode_path(parts.uri.path()).map(|path| String::from_utf8_lossy(&path).into_owned());
    let matched = path.as_deref().and_then(route);
    let mut response = match &path {
        Some(path) => app.serve(&parts, body, path, matched).await,
        None => detail(400, "Bad Request"),
    };
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("default-src 'self'; frame-ancestors 'none'"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    if path.is_some_and(|path| {
        matches!(
            path.as_str(),
            "/" | "/settlement-lineage" | "/flex-schedules"
        ) || path.starts_with("/api/")
    }) {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    app.duration
        .with_label_values(&[
            method_label(&method),
            matched.unwrap_or("unmatched"),
            response.status().as_str(),
        ])
        .observe(started.elapsed().as_secs_f64());
    response
}

impl Inner {
    fn unauthorized(&self, parts: &Parts, matched: Option<&str>, name: Option<&str>) -> Response {
        let peer = parts.extensions.get::<ConnectInfo<SocketAddr>>();
        let remote_addr = peer.map(|ConnectInfo(peer)| peer.to_string());
        let user = name.filter(|name| self.settings.users.0.contains_key(*name));
        tracing::warn!(
            remote_addr,
            path = matched.unwrap_or_default(),
            user,
            user_known = user.is_some(),
            "dashboard authentication failed"
        );
        let mut response = detail(401, "Valid Basic authentication is required");
        if !login::is_browser(&parts.headers) {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                HeaderValue::from_static(r#"Basic realm="jammy-dashboard""#),
            );
        }
        response
    }

    async fn serve(
        &self,
        parts: &Parts,
        body: Body,
        path: &str,
        matched: Option<&'static str>,
    ) -> Response {
        let users = &self.settings.users;
        if matches!(path, LOGIN | LOGOUT) {
            return self.login.handle(parts, body, users).await;
        }
        let public = path.strip_prefix("/static/").filter(|name| {
            matches!(parts.method, Method::GET | Method::HEAD)
                && !PRIVATE_ASSETS.contains(name)
                && ASSETS.iter().any(|asset| asset.name == *name)
        });
        if let Some(name) = public {
            return asset(parts, name);
        }
        let Some(user) = self.login.user(&parts.headers, users) else {
            let page = !path.starts_with("/api/") && !path.starts_with("/static/");
            if page && login::is_visit(parts) {
                return login::visit(parts);
            }
            let credentials = basicauth::credentials(&parts.headers);
            let name = credentials.as_ref().map(|(name, _)| name.as_str());
            return self.unauthorized(parts, matched, name);
        };
        let Some(matched) = matched else {
            return redirect(parts, path).unwrap_or_else(|| detail(404, "Not Found"));
        };
        let is_static = matched == "/static/";
        match parts.method {
            Method::GET => {}
            Method::HEAD if is_static => {}
            Method::POST if matched == "/api/instructions" => {
                return self.proxy.handle(parts, body, &user.name).await;
            }
            Method::POST if matched == "/api/flex-schedules" => {
                let Some(flex) = &self.flex else {
                    return detail(404, "Resource not found");
                };
                return flex.handle(&self.pool, parts, body, &user.name).await;
            }
            _ => return not_allowed(!is_static),
        }
        let rest = &path[matched.len()..];
        match matched {
            "/" => asset(parts, "index.html"),
            "/settlement-lineage" if self.catalog.is_some() => {
                asset(parts, "settlement-lineage.html")
            }
            "/settlement-lineage" => detail(404, "Resource not found"),
            "/api/settlement-lineage" => self.settlement_lineage(parts).await,
            "/flex-schedules" if self.flex.is_some() => asset(parts, "flex-schedules.html"),
            "/flex-schedules" | "/api/flex-schedules" => detail(404, "Resource not found"),
            "/static/" => asset(parts, rest.trim_start_matches('/')),
            "/api/session" => {
                let portal = &self.settings.business_portal;
                let mut session = json!({
                    "user": user.name, "session": user.session, "business_portal": portal,
                    "recovery_center": self.settings.recovery_center,
                });
                if self.catalog.is_some() {
                    session["settlement_lineage"] = json!(true);
                }
                if self.flex.is_some() {
                    session["flex_schedules"] = json!(true);
                }
                json_response(200, "application/json", &session)
            }
            _ => self.query(parts, matched, rest).await,
        }
    }

    async fn settlement_lineage(&self, parts: &Parts) -> Response {
        let Some(catalog) = &self.catalog else {
            return detail(404, "Resource not found");
        };
        let raw = parts.uri.query().unwrap_or_default();
        let id = query::last(raw, "id");
        let Some(id) = id.as_deref().filter(|id| settlement_digest(id).is_some()) else {
            return detail(400, "A SHA-256 settlement ID is required");
        };
        match catalog.lookup(id).await {
            Ok(result) => json_response(200, "application/json", &result),
            Err(_) => problem(
                503,
                "lineage_unavailable",
                "Unable to verify settlement lineage",
                None,
            ),
        }
    }

    async fn page(
        &self,
        raw: &str,
        route: &'static str,
        query: impl Future<Output = Result<Page>> + Send + 'static,
    ) -> Response {
        let result = if raw.is_empty() {
            let ttl = match route {
                "/api/trend" => TREND_CACHE_TTL,
                _ => CACHE_TTL,
            };
            self.cache.load(route, ttl, QUERY_TIMEOUT, query).await
        } else {
            let result = tokio::time::timeout(QUERY_TIMEOUT, query).await;
            let result = result.context("query timed out").flatten();
            result.map(Arc::new).map_err(Arc::new)
        };
        match result {
            Ok(page) => page.response(),
            Err(error) => failed(route, &error),
        }
    }

    async fn query(&self, parts: &Parts, matched: &'static str, id: &str) -> Response {
        let pool = &self.pool;
        let max_age = self.settings.state_max_age.as_secs() as f64;
        let grace = self.settings.grace.as_secs() as f64;
        let raw = parts.uri.query().unwrap_or_default();
        let selected = query::last(raw, "instruction_id").filter(|_| matched == "/api/plants/");
        let nul = |text: &str| text.contains('\0');
        if nul(id) || selected.as_deref().is_some_and(nul) {
            return detail(404, "Resource not found");
        }
        match matched {
            "/api/sites" => json_response(200, "application/json", &self.settings.sites),
            "/api/map-resources" => {
                let pool = pool.clone();
                let ids: Vec<_> = self
                    .settings
                    .sites
                    .iter()
                    .filter(|(_, site)| matches!(site.kind.as_deref(), Some("ess" | "datacenter")))
                    .map(|(id, _)| id.clone())
                    .collect();
                let query = async move {
                    Ok(Page::new(
                        &queries::map_resources(&pool, max_age, &ids).await?,
                        None,
                    ))
                };
                self.page("", matched, query).await
            }
            "/api/overview" => {
                let pool = pool.clone();
                let query = async move {
                    let data = queries::overview(&pool, max_age).await?;
                    Ok(Page::new(&data, data.basis_as_of))
                };
                self.page(raw, matched, query).await
            }
            "/api/ranking" => {
                let pool = pool.clone();
                let query =
                    async move { Ok(Page::new(&queries::ranking(&pool, max_age).await?, None)) };
                self.page(raw, matched, query).await
            }
            "/api/trend" => {
                let pool = pool.clone();
                let query = async move { Ok(Page::new(&queries::trend(&pool).await?, None)) };
                self.page("", matched, query).await
            }
            "/api/instructions" => match query::integer(raw, "limit", 50, 200) {
                Ok(limit) => {
                    let pool = pool.clone();
                    let query = async move {
                        Ok(Page::new(&queries::instructions(&pool, limit).await?, None))
                    };
                    self.page(raw, matched, query).await
                }
                Err(response) => *response,
            },
            "/api/anomalies" => match query::integer(raw, "minutes", 60, 1440) {
                Ok(minutes) => {
                    let pool = pool.clone();
                    let query = async move {
                        Ok(Page::new(&queries::anomalies(&pool, minutes).await?, None))
                    };
                    self.page(raw, matched, query).await
                }
                Err(response) => *response,
            },
            "/api/system" => {
                let pool = pool.clone();
                let query =
                    async move { Ok(Page::new(&queries::system(&pool, max_age).await?, None)) };
                self.page("", matched, query).await
            }
            "/api/audit" => {
                let kind = query::last(raw, "kind").unwrap_or_default();
                let id = query::last(raw, "instruction_id").unwrap_or_default();
                if nul(&id) || !queries::AUDIT_KINDS.contains(&kind.as_str()) {
                    return detail(400, "Bad Request");
                }
                let minutes = query::integer(raw, "minutes", 1440, 10080);
                let page = query::integer(raw, "page", 1, 100);
                match (minutes, page) {
                    (Ok(minutes), Ok(page)) => {
                        let pool = pool.clone();
                        let query = async move {
                            let audit = queries::audit(&pool, minutes, page, &kind, &id).await?;
                            Ok(Page::new(&audit, None))
                        };
                        self.page(raw, matched, query).await
                    }
                    (Err(response), _) | (_, Err(response)) => *response,
                }
            }
            "/api/instructions/" => answer(matched, queries::instruction_detail(pool, id)).await,
            _ => match selected {
                Some(selected) => {
                    let plant = queries::plant_for_instruction(pool, id, &selected, max_age, grace);
                    answer(matched, plant).await
                }
                None => answer(matched, queries::recent_plant(pool, id, max_age)).await,
            },
        }
    }
}

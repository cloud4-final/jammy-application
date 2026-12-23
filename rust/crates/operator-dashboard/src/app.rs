use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::response::{IntoResponse, Response};
use deadpool_postgres::Pool;
use http::request::Parts;
use http::{HeaderValue, Method, StatusCode, header};
use jammy_common::basicauth;
use jammy_common::httpserver::{decode_path, method_label};
use jammy_common::obs::Metrics;
use jammy_common::problem::go_json;
use prometheus::HistogramVec;
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::queries::{self, StoredInstruction};
use crate::query;
use crate::settings::Settings;
use crate::submit::{Proxy, host};

pub const PROBLEM: &str = "application/problem+json";
const QUERY_TIMEOUT: Duration = Duration::from_secs(5);
const PAGES: [&str; 5] = [
    "/",
    "/api/overview",
    "/api/instructions",
    "/api/ranking",
    "/api/anomalies",
];
const PREFIXES: [&str; 3] = ["/static/", "/api/instructions/", "/api/plants/"];

struct Asset {
    name: &'static str,
    media: &'static str,
    data: &'static [u8],
}

const ASSETS: [Asset; 3] = [
    Asset {
        name: "index.html",
        media: "text/html; charset=utf-8",
        data: include_bytes!("../static/index.html"),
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
];

struct Inner {
    pool: Pool,
    settings: Settings,
    proxy: Proxy,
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

pub fn query_response<T: Serialize>(route: &str, result: Result<Option<T>>) -> Response {
    match result {
        Ok(Some(data)) => json_response(200, "application/json", &data),
        Ok(None) => detail(404, "Resource not found"),
        Err(error) if error.is::<StoredInstruction>() => {
            tracing::error!(error = %error, "query failed");
            detail(500, "Internal Server Error")
        }
        Err(error) => {
            tracing::warn!(route, error = format!("{error:#}"), "query failed");
            detail(503, "Database unavailable")
        }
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
        let proxy = Proxy::new(&settings.upstream, settings.secret.clone())?;
        Ok(Self(Arc::new(Inner {
            pool,
            settings,
            proxy,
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
    if path.is_some_and(|path| path.starts_with("/api/")) {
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
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static(r#"Basic realm="jammy-dashboard""#),
        );
        response
    }

    async fn serve(
        &self,
        parts: &Parts,
        body: Body,
        path: &str,
        matched: Option<&'static str>,
    ) -> Response {
        let credentials = basicauth::credentials(&parts.headers);
        let user = match &credentials {
            Some((name, password)) if self.settings.users.accepts(name, password) => name,
            _ => {
                let name = credentials.as_ref().map(|(name, _)| name.as_str());
                return self.unauthorized(parts, matched, name);
            }
        };
        let Some(matched) = matched else {
            return redirect(parts, path).unwrap_or_else(|| detail(404, "Not Found"));
        };
        let is_static = matched == "/static/";
        match parts.method {
            Method::GET => {}
            Method::HEAD if is_static => {}
            Method::POST if matched == "/api/instructions" => {
                return self.proxy.handle(parts, body, user).await;
            }
            _ => return not_allowed(!is_static),
        }
        let rest = &path[matched.len()..];
        match matched {
            "/" => asset(parts, "index.html"),
            "/static/" => asset(parts, rest.trim_start_matches('/')),
            _ => self.query(parts, matched, rest).await,
        }
    }

    async fn query(&self, parts: &Parts, matched: &str, id: &str) -> Response {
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
            "/api/overview" => answer(matched, queries::overview(pool, max_age)).await,
            "/api/ranking" => answer(matched, queries::ranking(pool, max_age)).await,
            "/api/instructions" => match query::integer(raw, "limit", 50, 200) {
                Ok(limit) => answer(matched, queries::instructions(pool, limit)).await,
                Err(response) => *response,
            },
            "/api/anomalies" => match query::integer(raw, "minutes", 60, 1440) {
                Ok(minutes) => answer(matched, queries::anomalies(pool, minutes)).await,
                Err(response) => *response,
            },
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

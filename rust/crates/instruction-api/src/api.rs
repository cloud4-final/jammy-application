use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use http::request::Parts;
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use jammy_common::hmacauth::Auth;
use jammy_common::httpserver::{BodyError, decode_path, method_label, read_body};
use jammy_common::obs::{self, Metrics};
use jammy_common::{instruction, problem};
use prometheus::{HistogramVec, IntCounterVec};
use serde::Serialize;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::repo::{Store, StoreError, Stored, Submission};

const COLLECTION: &str = "/v1/instructions";
const ITEM_PREFIX: &str = "/v1/instructions/";
const ITEM_ROUTE: &str = "/v1/instructions/{id}";
const UNMATCHED: &str = "unmatched";
const FENCED_LOG_EVERY: u64 = 100;
const BODY_TIMEOUT: Duration = Duration::from_secs(10);
const IDEMPOTENCY_HEADER: &str = "idempotency-key";
const RESULTS: [&str; 8] = [
    "existing",
    "accepted",
    "unauthorized",
    "not_found",
    "conflict",
    "invalid",
    "error",
    "fenced",
];

pub struct Options {
    pub max_body: usize,
    pub epoch_headers: Vec<String>,
    pub id_fields: Vec<String>,
    pub post_paths: Vec<String>,
}

impl Default for Options {
    fn default() -> Self {
        let owned = |values: [&str; 2]| values.map(str::to_owned).to_vec();
        Self {
            max_body: 65536,
            epoch_headers: owned(["X-Jammy-Lease-Epoch", "X-Lease-Epoch"]),
            id_fields: owned(["instruction_id", "command_id"]),
            post_paths: owned([COLLECTION, "/commands"]),
        }
    }
}

struct Inner {
    auth: Auth,
    store: Arc<dyn Store>,
    options: Options,
    requests: IntCounterVec,
    duration: HistogramVec,
    fenced: AtomicU64,
}

#[derive(Clone)]
pub struct Api(Arc<Inner>);

#[derive(Clone, Copy)]
struct Fenced;

fn problem_with(status: u16, code: &str) -> Response {
    let (title, detail) = match code {
        "bad_signature" => (
            "Invalid signature",
            "Valid HMAC authentication is required.",
        ),
        "stale_timestamp" => (
            "Stale timestamp",
            "The request timestamp is outside the allowed skew.",
        ),
        "unknown_key" => ("Unknown key", "The signing key is not recognized."),
        "payload_too_large" => (
            "Payload too large",
            "The request body exceeds the configured size limit.",
        ),
        "conflict" => (
            "Instruction conflict",
            "This instruction ID was used with a different body.",
        ),
        "stale_epoch" => (
            "Stale lease epoch",
            "The lease epoch is older than the local site epoch.",
        ),
        "invalid_body" => (
            "Invalid body",
            "The body does not match the instruction contract.",
        ),
        "not_found" => ("Not found", "The requested resource does not exist."),
        "unavailable" => ("Unavailable", "The service could not complete the request."),
        _ => ("Bad request", "The request could not be processed."),
    };
    let body = problem::body(code, title, status, detail);
    respond(status, "application/problem+json", body)
}

fn problem(code: &str) -> Response {
    let status = match code {
        "bad_signature" | "stale_timestamp" | "unknown_key" => 401,
        "payload_too_large" => 413,
        "conflict" | "stale_epoch" => 409,
        "invalid_body" => 422,
        "not_found" => 404,
        "unavailable" => 503,
        _ => 400,
    };
    problem_with(status, code)
}

fn respond(status: u16, media: &'static str, body: String) -> Response {
    let status = StatusCode::from_u16(status).expect("valid status");
    (status, [(header::CONTENT_TYPE, media)], body).into_response()
}

fn json<T: Serialize>(status: u16, value: &T) -> Response {
    let body = serde_json::to_string(value).expect("serializable value");
    respond(status, "application/json", body)
}

fn closing(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response
}

fn unauthorized(reason: &str, key_id: Option<&str>) -> Response {
    match key_id {
        Some(key_id) => tracing::warn!(reason, key_id, "Instruction request unauthorized"),
        None if reason == "unknown_key" => {
            tracing::warn!(
                reason,
                key_known = false,
                "Instruction request unauthorized"
            );
        }
        None => tracing::warn!(reason, "Instruction request unauthorized"),
    }
    problem(reason)
}

fn rejected(reason: &str, key_id: &str, instruction_id: &str) -> Response {
    let response = problem(reason);
    let status = response.status().as_u16();
    tracing::info!(
        reason,
        status,
        key_id,
        instruction_id,
        "Instruction rejected"
    );
    response
}

fn unavailable(error: &StoreError) -> Response {
    tracing::warn!(error = %error, "Instruction store unavailable");
    problem("unavailable")
}

fn result_label(response: &Response) -> &'static str {
    match response.status().as_u16() {
        _ if response.extensions().get::<Fenced>().is_some() => "fenced",
        200 => "existing",
        202 => "accepted",
        401 => "unauthorized",
        404 => "not_found",
        409 => "conflict",
        500.. => "error",
        _ => "invalid",
    }
}

fn idempotency_key(headers: &HeaderMap) -> Result<Option<String>, ()> {
    let mut values = headers.get_all(IDEMPOTENCY_HEADER).iter();
    match (values.next(), values.next()) {
        (None, _) => Ok(None),
        (Some(value), None) => {
            let bytes = value.as_bytes();
            let visible = bytes.iter().all(u8::is_ascii_graphic);
            if !(1..=255).contains(&bytes.len()) || !visible {
                return Err(());
            }
            Ok(Some(String::from_utf8_lossy(bytes).into_owned()))
        }
        _ => Err(()),
    }
}

impl Api {
    pub fn new(
        auth: Auth,
        store: Arc<dyn Store>,
        options: Options,
        metrics: &Metrics,
    ) -> Result<Self> {
        let requests = metrics.counter(
            "jammy_instruction_requests_total",
            "Instruction requests by result.",
            &["result"],
        )?;
        for result in RESULTS {
            requests.with_label_values(&[result]);
        }
        Ok(Self(Arc::new(Inner {
            auth,
            store,
            options,
            requests,
            duration: metrics.http_duration()?,
            fenced: AtomicU64::new(0),
        })))
    }

    pub fn router(&self) -> Router {
        Router::new().fallback(handle).with_state(self.clone())
    }
}

async fn handle(State(api): State<Api>, request: Request) -> Response {
    let started = Instant::now();
    let inner = api.0;
    let raw = request.uri().path();
    let path = decode_path(raw).map(String::from_utf8);
    let route = match &path {
        Some(Ok(path)) => inner.route(path),
        _ if raw.starts_with(ITEM_PREFIX) => ITEM_ROUTE,
        _ => UNMATCHED,
    };
    let method = request.method().clone();
    let name = if route == UNMATCHED {
        method.to_string()
    } else {
        format!("{method} {route}")
    };
    let span = tracing::info_span!(
        "request",
        otel.name = name,
        otel.kind = "server",
        otel.status_code = tracing::field::Empty,
        http.request.method = %method,
        http.route = tracing::field::Empty,
        http.response.status_code = tracing::field::Empty,
    );
    let _ = span.set_parent(obs::extract_http(request.headers()));
    if route != UNMATCHED {
        span.record("http.route", route);
    }
    let route = route.to_owned();
    let work = {
        let (inner, route) = (inner.clone(), route.clone());
        async move {
            match path {
                None => closing(problem("bad_request")),
                Some(Err(_)) => problem("not_found"),
                Some(Ok(path)) => inner.dispatch(request, &route, &path).await,
            }
        }
    };
    let response = tokio::spawn(work.instrument(span.clone()))
        .await
        .unwrap_or_else(|error| {
            span.in_scope(|| tracing::error!(error = %error, "Instruction request failed (panic)"));
            problem_with(500, "unavailable")
        });
    let status = response.status();
    span.record("http.response.status_code", status.as_u16());
    if status.is_server_error() {
        span.record("otel.status_code", "ERROR");
    }
    if route != "/" {
        let result = result_label(&response);
        inner.requests.with_label_values(&[result]).inc();
    }
    inner
        .duration
        .with_label_values(&[method_label(&method), &route, status.as_str()])
        .observe(started.elapsed().as_secs_f64());
    response
}

impl Inner {
    fn route<'a>(&self, path: &'a str) -> &'a str {
        if path == "/" || self.options.post_paths.iter().any(|post| post == path) {
            path
        } else if path.starts_with(ITEM_PREFIX) {
            ITEM_ROUTE
        } else {
            UNMATCHED
        }
    }

    async fn dispatch(&self, request: Request, route: &str, path: &str) -> Response {
        let allowed = match route {
            UNMATCHED => return problem("not_found"),
            "/" | ITEM_ROUTE => Method::GET,
            _ => Method::POST,
        };
        if request.method() != allowed {
            let mut response = problem_with(405, "bad_request");
            let allowed = HeaderValue::from_str(allowed.as_str()).expect("method name");
            response.headers_mut().insert(header::ALLOW, allowed);
            return response;
        }
        let (parts, body) = request.into_parts();
        let result = match route {
            "/" => return respond(200, "application/json", r#"{"status":"ok"}"#.into()),
            ITEM_ROUTE => self.get(&parts, body, &path[ITEM_PREFIX.len()..]).await,
            _ => self.post(&parts, body).await,
        };
        result.unwrap_or_else(|response| response)
    }

    async fn authenticate(&self, parts: &Parts, body: Body) -> Result<(Vec<u8>, String), Response> {
        let signed = self
            .auth
            .validate_headers(&parts.headers)
            .map_err(|code| closing(unauthorized(code, None)))?;
        let declared = parts
            .headers
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()?.parse::<u64>().ok());
        let limit = self.options.max_body;
        if declared.is_some_and(|size| size > limit as u64) {
            return Err(closing(problem("payload_too_large")));
        }
        let body = read_body(body, limit, BODY_TIMEOUT)
            .await
            .map_err(|error| {
                closing(problem(match error {
                    BodyError::TooLarge => "payload_too_large",
                    BodyError::Interrupted => "bad_request",
                }))
            })?;
        let path = parts.uri.path();
        if !path.is_ascii() || !signed.verify(parts.method.as_str(), path, &body) {
            return Err(unauthorized("bad_signature", Some(&signed.key_id)));
        }
        Ok((body.into(), signed.key_id))
    }

    fn lease_epoch(&self, headers: &HeaderMap) -> Result<Option<i64>, Response> {
        let names = &self.options.epoch_headers;
        let Some(value) = names.iter().find_map(|name| headers.get(name)) else {
            return Ok(None);
        };
        value
            .to_str()
            .ok()
            .filter(|text| (1..=19).contains(&text.len()))
            .filter(|text| text.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|text| text.parse().ok())
            .map(Some)
            .ok_or_else(|| problem("bad_request"))
    }

    async fn post(&self, parts: &Parts, body: Body) -> Result<Response, Response> {
        let (body, key_id) = self.authenticate(parts, body).await?;
        let instruction = instruction::parse(&body, &self.options.id_fields)
            .map_err(|_| rejected("invalid_body", &key_id, ""))?;
        let lease_epoch = self.lease_epoch(&parts.headers)?;
        let idempotency_key =
            idempotency_key(&parts.headers).map_err(|()| problem("bad_request"))?;
        let id = instruction.id.clone();
        let submission = Submission {
            instruction,
            body,
            lease_epoch,
            key_id: key_id.clone(),
            idempotency_key,
        };
        let result = self.store.submit(submission).await;
        if !matches!(result, Err(StoreError::Fenced)) {
            self.fenced.store(0, Ordering::Relaxed);
        }
        Ok(match result {
            Ok(Stored::Created(receipt)) => {
                tracing::info!(instruction_id = id, key_id, "Instruction accepted");
                json(202, &receipt)
            }
            Ok(Stored::Existing(receipt)) => json(200, &receipt),
            Err(StoreError::StaleEpoch) => rejected("stale_epoch", &key_id, &id),
            Err(StoreError::Conflict) => rejected("conflict", &key_id, &id),
            Err(error @ StoreError::Fenced) => {
                let count = self.fenced.fetch_add(1, Ordering::Relaxed) + 1;
                if count % FENCED_LOG_EVERY == 1 {
                    tracing::warn!(error = %error, rejected_in_period = count, "Instruction write fenced");
                }
                let mut response = problem("unavailable");
                response.extensions_mut().insert(Fenced);
                response
            }
            Err(error) => unavailable(&error),
        })
    }

    async fn get(&self, parts: &Parts, body: Body, id: &str) -> Result<Response, Response> {
        self.authenticate(parts, body).await?;
        if id.contains('\0') {
            return Err(problem("not_found"));
        }
        match self.store.detail(id).await {
            Ok(Some(detail)) => Ok(json(200, &detail)),
            Ok(None) => Err(problem("not_found")),
            Err(error) => Err(unavailable(&error)),
        }
    }
}

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use http::{HeaderMap, HeaderValue, StatusCode, header};
use jammy_common::codec::{self, HttpError};
use jammy_common::gate::{self, REJECT_REASONS, Verdict};
use jammy_common::hmacauth::{Auth, REPLAY_KEY_ID, REPLAY_RECEIVED_AT_HEADER, Signed};
use jammy_common::obs::{self, Metrics};
use jammy_common::{pb, problem};
use prometheus::{HistogramVec, IntCounter, IntCounterVec, IntGauge};
use serde::Serialize;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::leasegate::{Database, Gate};

pub const ROUTE: &str = "/v1/batches";
const REQUEST_OVERHEAD: i64 = 1 << 20;
const BODY_TIMEOUT: Duration = Duration::from_secs(30);
const STORE_TIMEOUT: Duration = Duration::from_secs(10);
const BLOCKING_DECODE_BYTES: usize = 1 << 20;
const CHECK_FAILURE_LIMIT: u32 = 3;
const CLIENT_CLOSED: u16 = 499;
const UNAVAILABLE: &str =
    "The batch was not stored or its storage was not confirmed; retry with the same batch_id";

#[derive(Clone)]
pub struct Config {
    pub instance: String,
    pub max_body: i64,
    pub max_decoded: i64,
    pub inflight: usize,
    pub inflight_bytes: i64,
    pub gate: gate::Config,
    pub replay: Option<Auth>,
}

impl Config {
    pub fn validate_budget(&self) -> anyhow::Result<()> {
        let needed = i128::from(REQUEST_OVERHEAD)
            + 2 * i128::from(self.max_body)
            + 4 * i128::from(self.max_decoded);
        anyhow::ensure!(
            needed <= i128::from(self.inflight_bytes),
            "INGEST_INFLIGHT_BYTES is too small for the configured request size limits"
        );
        Ok(())
    }

    fn request_bytes(&self, headers: &HeaderMap) -> i64 {
        let declared = headers
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()?.parse::<i64>().ok());
        let wire = declared.unwrap_or(self.max_body).min(self.max_body);
        let decoded = if is_zstd(headers) {
            0
        } else {
            wire.min(self.max_decoded)
        };
        REQUEST_OVERHEAD + 2 * wire + 4 * decoded
    }

    fn zstd_bytes(&self, wire: &[u8]) -> i64 {
        let limit = self.max_decoded as u64;
        let size = match codec::frame_header(wire) {
            None => 0,
            Some(frame) => frame
                .content_size
                .map_or(limit, |size| size.max(frame.window_size).min(limit)),
        };
        4 * size as i64
    }
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
}

fn is_zstd(headers: &HeaderMap) -> bool {
    header_text(headers, "content-encoding")
        .trim()
        .eq_ignore_ascii_case("zstd")
}

pub struct Batch {
    pub envelope: pb::EventBatch,
    pub wire: Bytes,
    pub protobuf: bool,
    pub encoding: String,
    pub ingest_id: String,
    pub received_at: DateTime<Utc>,
    pub verdict: Verdict,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("batch exceeds the broker max payload")]
    MaxPayload,
    #[error("{0}")]
    Failed(String),
}

#[async_trait]
pub trait Backend: Send + Sync {
    async fn prepare(&self) -> anyhow::Result<()>;
    async fn check(&self) -> bool;
    async fn store(&self, batch: &Batch) -> Result<bool, StoreError>;
}

#[derive(Serialize)]
struct Receipt<'a> {
    batch_id: &'a str,
    accepted: usize,
    rejected: usize,
    reasons: BTreeMap<&'static str, usize>,
    duplicate: bool,
}

struct Instruments {
    events: IntCounterVec,
    wire: IntCounter,
    decompressed: IntCounter,
    duration: HistogramVec,
    storage: prometheus::Histogram,
    inflight: IntGauge,
    gate_rejected: IntCounter,
}

impl Instruments {
    fn new(metrics: &Metrics, limit: usize) -> anyhow::Result<Self> {
        let events = metrics.counter(
            "jammy_ingest_events_total",
            "Events by result.",
            &["result", "reason"],
        )?;
        for result in ["accepted", "too_large", "canceled"] {
            events.with_label_values(&[result, ""]);
        }
        for reason in REJECT_REASONS {
            events.with_label_values(&["rejected", reason]);
        }
        let bytes = metrics.counter(
            "jammy_ingest_bytes_total",
            "Request bytes by kind.",
            &["kind"],
        )?;
        metrics
            .gauge("jammy_ingest_inflight_limit", "Inflight request limit.")?
            .set(limit as i64);
        Ok(Self {
            events,
            wire: bytes.with_label_values(&["wire"]),
            decompressed: bytes.with_label_values(&["decompressed"]),
            duration: metrics.http_duration()?,
            storage: metrics
                .duration(
                    "jammy_ingest_store_duration_seconds",
                    "Batch storage duration.",
                    &[],
                )?
                .with_label_values::<&str>(&[]),
            inflight: metrics.gauge(
                "jammy_ingest_inflight_requests",
                "Requests being processed.",
            )?,
            gate_rejected: metrics
                .counter(
                    "jammy_ingest_lease_gate_rejected_total",
                    "Batches rejected by the lease gate.",
                    &[],
                )?
                .with_label_values::<&str>(&[]),
        })
    }
}

struct Inner {
    config: Config,
    backend: Arc<dyn Backend>,
    slots: Semaphore,
    reserved: AtomicI64,
    ready: AtomicBool,
    draining: AtomicBool,
    lease: Option<Gate<Database>>,
    flex_lease: Option<Gate<Database>>,
    instruments: Instruments,
}

#[derive(Clone)]
pub struct Intake(Arc<Inner>);

struct Reservation<'a>(&'a AtomicI64, i64);

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::AcqRel);
    }
}

struct Inflight<'a>(&'a IntGauge);

impl Drop for Inflight<'_> {
    fn drop(&mut self) {
        self.0.dec();
    }
}

struct Record<'a> {
    instruments: &'a Instruments,
    started: Instant,
    status: u16,
}

impl Drop for Record<'_> {
    fn drop(&mut self) {
        self.instruments
            .duration
            .with_label_values(&["POST", ROUTE, self.status.to_string().as_str()])
            .observe(self.started.elapsed().as_secs_f64());
    }
}

struct Canceled<'a>(&'a IntCounterVec, u64);

impl Drop for Canceled<'_> {
    fn drop(&mut self) {
        if self.1 > 0 {
            self.0.with_label_values(&["canceled", ""]).inc_by(self.1);
        }
    }
}

fn problem(
    status: StatusCode,
    code: &str,
    title: &str,
    detail: &str,
    retry: Option<&'static str>,
) -> Response {
    let mut response = problem::response(status, code, title, detail);
    if let Some(retry) = retry {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static(retry));
    }
    response
}

fn busy() -> Response {
    problem(
        StatusCode::TOO_MANY_REQUESTS,
        "too_many_requests",
        "Too Many Requests",
        "Ingest is busy",
        Some("1"),
    )
}

fn unavailable() -> Response {
    problem(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "Unavailable",
        UNAVAILABLE,
        Some("2"),
    )
}

fn too_large(detail: &str) -> Response {
    problem(
        StatusCode::PAYLOAD_TOO_LARGE,
        "payload_too_large",
        "Payload Too Large",
        detail,
        None,
    )
}

fn bad_request(detail: &str) -> Response {
    problem(
        StatusCode::BAD_REQUEST,
        "bad_request",
        "Bad Request",
        detail,
        None,
    )
}

fn unauthorized(code: &str, detail: &str) -> Response {
    problem(StatusCode::UNAUTHORIZED, code, "Unauthorized", detail, None)
}

fn closing(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response
}

impl Intake {
    pub fn new(
        config: Config,
        backend: Arc<dyn Backend>,
        lease: Option<Gate<Database>>,
        metrics: &Metrics,
    ) -> anyhow::Result<Self> {
        Self::with_flex_lease(config, backend, lease, None, metrics)
    }

    pub fn with_flex_lease(
        config: Config,
        backend: Arc<dyn Backend>,
        lease: Option<Gate<Database>>,
        flex_lease: Option<Gate<Database>>,
        metrics: &Metrics,
    ) -> anyhow::Result<Self> {
        config.validate_budget()?;
        Ok(Self(Arc::new(Inner {
            slots: Semaphore::new(config.inflight),
            instruments: Instruments::new(metrics, config.inflight)?,
            config,
            backend,
            reserved: AtomicI64::new(0),
            ready: AtomicBool::new(false),
            draining: AtomicBool::new(false),
            lease,
            flex_lease,
        })))
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route(ROUTE, post(submit))
            .with_state(self.clone())
    }

    pub fn set_ready(&self, ready: bool) {
        self.0.ready.store(ready, Ordering::Release);
    }

    pub fn drain(&self) {
        self.0.draining.store(true, Ordering::Release);
    }

    pub fn ready(&self) -> bool {
        self.0.ready.load(Ordering::Acquire) && !self.0.draining.load(Ordering::Acquire)
    }

    pub async fn maintain(self, stop: CancellationToken) {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut refresh = None;
        let (mut prepared, mut failures, mut last_error) = (false, 0, String::new());
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                _ = ticker.tick() => {}
            }
            let mut healthy = true;
            if refresh.is_none_or(|at| Instant::now() >= at) {
                let result =
                    tokio::time::timeout(Duration::from_secs(5), self.0.backend.prepare()).await;
                let error = match result {
                    Ok(Ok(())) => String::new(),
                    Ok(Err(error)) => format!("{error:#}"),
                    Err(_) => "storage prepare timed out".to_owned(),
                };
                if error.is_empty() {
                    prepared = true;
                    refresh = Some(Instant::now() + Duration::from_secs(600));
                } else {
                    healthy = false;
                    refresh = None;
                    if error != last_error {
                        tracing::warn!(error, "Storage prepare failed");
                    }
                }
                last_error = error;
            }
            healthy = healthy && self.0.backend.check().await;
            failures = if healthy { 0 } else { failures + 1 };
            let ready = prepared && failures < CHECK_FAILURE_LIMIT;
            let was_ready = self.0.ready.load(Ordering::Acquire);
            if !ready {
                refresh = None;
                if was_ready {
                    tracing::warn!("Storage dependency unavailable");
                }
            } else if !was_ready {
                tracing::info!("Storage dependency ready");
            }
            self.set_ready(ready);
        }
    }
}

impl Inner {
    fn reserve(&self, weight: i64) -> Option<Reservation<'_>> {
        self.reserved
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                (weight <= self.config.inflight_bytes - used).then_some(used + weight)
            })
            .ok()
            .map(|_| Reservation(&self.reserved, weight))
    }

    async fn admit(&self, request: Request, received: DateTime<Utc>) -> Response {
        if self.draining.load(Ordering::Acquire) || !self.ready.load(Ordering::Acquire) {
            return closing(unavailable());
        }
        if let Some(lease) = &self.lease
            && let Err(error) = lease.check().await
        {
            self.instruments.gate_rejected.inc();
            tracing::debug!(
                status = 503,
                reason = "lease_stale",
                error,
                "Batch rejected"
            );
            return closing(unavailable());
        }
        let Ok(_slot) = self.slots.try_acquire() else {
            tracing::debug!(status = 429, reason = "inflight_limit", "Batch rejected");
            return closing(busy());
        };
        self.instruments.inflight.inc();
        let _inflight = Inflight(&self.instruments.inflight);
        let Some(_reserved) = self.reserve(self.config.request_bytes(request.headers())) else {
            tracing::debug!(status = 429, reason = "inflight_bytes", "Batch rejected");
            return closing(busy());
        };
        self.accept(request, received)
            .await
            .unwrap_or_else(|response| response)
    }

    fn replay_headers(
        &self,
        headers: &HeaderMap,
    ) -> Result<(Signed, i64, DateTime<Utc>), Response> {
        let value = header_text(headers, REPLAY_RECEIVED_AT_HEADER);
        let received = value
            .bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| value.parse::<i64>().ok())
            .flatten()
            .filter(|ms| *ms > 0)
            .and_then(|ms| Some((ms, DateTime::from_timestamp_millis(ms)?)));
        let Some((millis, received)) = received else {
            return Err(bad_request(&format!("Invalid {REPLAY_RECEIVED_AT_HEADER}")));
        };
        let Some(auth) = &self.config.replay else {
            return Err(unauthorized("unauthorized", "Replay is not enabled"));
        };
        let signed = auth
            .validate_headers(headers)
            .and_then(|signed| {
                if signed.key_id == REPLAY_KEY_ID {
                    Ok(signed)
                } else {
                    Err("unknown_key")
                }
            })
            .map_err(|code| unauthorized(code, "Replay authentication failed"))?;
        Ok((signed, millis, received))
    }

    async fn read_body(&self, body: Body) -> Result<Bytes, Response> {
        let limit = self.config.max_body as usize;
        let mut stream = body.into_data_stream();
        let mut first = Bytes::new();
        let mut joined: Vec<u8> = Vec::new();
        let read = async {
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|error| {
                    tracing::debug!(status = 400, reason = "body_interrupted", error = %error, "Batch rejected");
                    bad_request("Request body was interrupted")
                })?;
                if first.len() + joined.len() + chunk.len() > limit {
                    tracing::debug!(status = 413, reason = "wire_limit", "Batch rejected");
                    return Err(closing(too_large(
                        "Request body exceeds the wire size limit",
                    )));
                }
                if first.is_empty() && joined.is_empty() {
                    first = chunk;
                } else {
                    joined.extend_from_slice(&std::mem::take(&mut first));
                    joined.extend_from_slice(&chunk);
                }
            }
            Ok(if joined.is_empty() {
                first
            } else {
                joined.into()
            })
        };
        tokio::time::timeout(BODY_TIMEOUT, read)
            .await
            .unwrap_or_else(|_| Err(closing(bad_request("Request body was interrupted"))))
    }

    async fn accept(
        &self,
        request: Request,
        mut received: DateTime<Utc>,
    ) -> Result<Response, Response> {
        let (parts, body) = request.into_parts();
        let headers = parts.headers;
        let replay = headers
            .keys()
            .any(|name| name.as_str().starts_with("x-jammy-replay-"));
        let signed = if replay {
            Some(self.replay_headers(&headers)?)
        } else {
            None
        };
        if header_text(&headers, "content-length")
            .parse::<i64>()
            .is_ok_and(|size| size > self.config.max_body)
        {
            tracing::debug!(status = 413, reason = "wire_limit", "Batch rejected");
            return Err(closing(too_large(
                "Request body exceeds the wire size limit",
            )));
        }
        let wire = self.read_body(body).await?;
        if let Some((signed, millis, original)) = signed {
            if !signed.verify_replay(parts.method.as_str(), parts.uri.path(), &wire, millis) {
                tracing::debug!(status = 401, reason = "bad_signature", "Replay rejected");
                return Err(unauthorized(
                    "bad_signature",
                    "Replay authentication failed",
                ));
            }
            received = original;
        }
        self.instruments.wire.inc_by(wire.len() as u64);
        let media = header_text(&headers, "content-type").to_owned();
        let encoding = header_text(&headers, "content-encoding")
            .trim()
            .to_ascii_lowercase();
        let mut decoded_bytes = wire.len();
        let _decoded = if encoding == "zstd" {
            let weight = self.config.zstd_bytes(&wire);
            decoded_bytes = decoded_bytes.max(weight as usize / 4);
            Some(self.reserve(weight).ok_or_else(|| {
                tracing::debug!(status = 429, reason = "inflight_bytes", "Batch rejected");
                busy()
            })?)
        } else {
            None
        };

        let limits = (
            self.config.max_body as usize,
            self.config.max_decoded as usize,
        );
        let gate_config = self.config.gate;
        let decode = {
            let (wire, media, encoding) = (wire.clone(), media.clone(), encoding.clone());
            move || {
                let (envelope, raw) =
                    codec::decode_batch(wire, &media, &encoding, limits.0, limits.1)?;
                let verdict = gate::validate(&envelope, received, gate_config);
                Ok::<_, HttpError>((envelope, raw.len(), verdict))
            }
        };
        let decoded = if decoded_bytes > BLOCKING_DECODE_BYTES {
            tokio::task::spawn_blocking(decode).await.map_err(|error| {
                tracing::error!(error = %error, "Batch decode failed");
                unavailable()
            })?
        } else {
            decode()
        };
        let (envelope, raw_len, verdict) = decoded.map_err(|error| {
            tracing::debug!(status = error.status, size = wire.len(), error = %error, "Batch rejected");
            if error.status == 413 { too_large(error.message) } else { bad_request(error.message) }
        })?;
        self.instruments.decompressed.inc_by(raw_len as u64);
        if let Some(lease) = &self.flex_lease
            && envelope
                .events
                .iter()
                .any(|event| matches!(event.profile.as_str(), "ess" | "datacenter"))
            && let Err(error) = lease.check().await
        {
            self.instruments.gate_rejected.inc();
            tracing::debug!(
                status = 503,
                reason = "flex_lease_inactive",
                error,
                "Batch rejected"
            );
            return Err(unavailable());
        }
        let batch = Batch {
            protobuf: media
                .split(';')
                .next()
                .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/x-protobuf")),
            envelope,
            wire,
            encoding,
            ingest_id: self.config.instance.clone(),
            received_at: received,
            verdict,
        };
        Ok(self.store(&batch).await)
    }

    async fn store(&self, batch: &Batch) -> Response {
        let batch_id = batch.envelope.batch_id.as_str();
        let events = &self.instruments.events;
        let mut canceled = Canceled(events, batch.envelope.events.len() as u64);
        let started = Instant::now();
        let result = tokio::time::timeout(STORE_TIMEOUT, self.backend.store(batch)).await;
        canceled.1 = 0;
        self.instruments
            .storage
            .observe(started.elapsed().as_secs_f64());
        let duplicate = match result {
            Ok(Ok(duplicate)) => duplicate,
            Ok(Err(StoreError::MaxPayload)) => {
                tracing::warn!(
                    batch_id,
                    size = batch.wire.len(),
                    "Batch exceeds storage max payload"
                );
                events
                    .with_label_values(&["too_large", ""])
                    .inc_by(batch.envelope.events.len() as u64);
                return too_large(
                    "Batch exceeds the storage max payload; split it into smaller batches",
                );
            }
            Ok(Err(error)) => {
                tracing::warn!(batch_id, error = %error, "Batch storage failed");
                return unavailable();
            }
            Err(_) => {
                tracing::warn!(
                    batch_id,
                    error = "storage deadline exceeded",
                    "Batch storage failed"
                );
                return unavailable();
            }
        };
        let mut receipt = Receipt {
            batch_id,
            accepted: 0,
            rejected: 0,
            reasons: BTreeMap::new(),
            duplicate,
        };
        if !duplicate {
            receipt.accepted = batch.verdict.accepted.len();
            receipt.rejected = batch.verdict.rejected.len();
            for (_, reason) in &batch.verdict.rejected {
                *receipt.reasons.entry(reason).or_default() += 1;
            }
            events
                .with_label_values(&["accepted", ""])
                .inc_by(receipt.accepted as u64);
            for (reason, count) in &receipt.reasons {
                events
                    .with_label_values(&["rejected", *reason])
                    .inc_by(*count as u64);
            }
        }
        let body = problem::go_json(&receipt) + "\n";
        (
            StatusCode::ACCEPTED,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response()
    }
}

async fn submit(State(intake): State<Intake>, request: Request) -> Response {
    let span = tracing::info_span!(
        "request",
        otel.name = "POST /v1/batches",
        otel.kind = "server",
        otel.status_code = tracing::field::Empty,
        http.request.method = "POST",
        http.route = ROUTE,
        http.response.status_code = tracing::field::Empty,
    );
    let _ = span.set_parent(obs::extract_http(request.headers()));
    let recorded = span.clone();
    async move {
        let inner = &intake.0;
        let mut record = Record {
            instruments: &inner.instruments,
            started: Instant::now(),
            status: CLIENT_CLOSED,
        };
        let response = inner.admit(request, Utc::now()).await;
        record.status = response.status().as_u16();
        recorded.record("http.response.status_code", record.status);
        if response.status().is_server_error() {
            recorded.record("otel.status_code", "ERROR");
        }
        response
    }
    .instrument(span)
    .await
}

#[cfg(test)]
mod tests;

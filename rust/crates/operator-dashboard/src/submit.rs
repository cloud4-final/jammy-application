use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use axum::body::Body;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use deadpool_postgres::Pool;
use http::request::Parts;
use http::{HeaderMap, Request, StatusCode, Uri, header};
use http_body_util::{BodyExt, Full};
use jammy_common::hmacauth::sign;
use jammy_common::httpclient::{self, HttpClient};
use jammy_common::httpserver::{BodyError, read_body};
use jammy_common::instruction::{Instruction, parse_dashboard};
use serde::de::IgnoredAny;

use crate::app::{PROBLEM, problem};
use crate::queries;

const PATH: &str = "/v1/instructions";
const MAX_BODY: usize = 64 * 1024;
const BODY_TIMEOUT: Duration = Duration::from_secs(5);
const SUBMIT_TIMEOUT: Duration = Duration::from_secs(5);

const WINDOW: TimeDelta = TimeDelta::seconds(900);
const CLOCK_SKEW: TimeDelta = TimeDelta::seconds(300);

#[async_trait]
pub trait Basis: Send + Sync {
    async fn latest(&self, keys: Option<&[String]>) -> Result<Option<DateTime<Utc>>>;
}

pub struct Stored {
    pub pool: Pool,
    pub max_age: Duration,
}

#[async_trait]
impl Basis for Stored {
    async fn latest(&self, keys: Option<&[String]>) -> Result<Option<DateTime<Utc>>> {
        let max_age = self.max_age.as_secs().min(WINDOW.num_seconds() as u64) as f64;
        let query = queries::submit_basis(&self.pool, max_age, keys);
        tokio::time::timeout(SUBMIT_TIMEOUT, query)
            .await
            .context("basis query timed out")?
    }
}

#[derive(Debug, PartialEq)]
enum Rejection {
    Time,
    Basis,
}

impl Rejection {
    fn response(&self) -> Response {
        let (code, title) = match self {
            Self::Time => (
                "invalid_submission_time",
                "The validity or measurement time is outside the allowed window",
            ),
            Self::Basis => (
                "invalid_basis",
                "The measurement basis could not be verified",
            ),
        };
        problem(422, code, title, None)
    }
}

async fn verify(
    draft: &Instruction,
    basis: &dyn Basis,
    max_age: Duration,
    now: impl Fn() -> DateTime<Utc>,
) -> Result<(), Rejection> {
    let max_age = TimeDelta::from_std(max_age).map_or(WINDOW, |max_age| max_age.min(WINDOW));
    let fresh = |basis: DateTime<Utc>, now| basis >= now - max_age && basis <= now + CLOCK_SKEW;
    let started = now();
    let shown = draft.basis_as_of.filter(|shown| fresh(*shown, started));
    let (Some(shown), true) = (
        shown,
        draft.valid_until > started && draft.valid_until <= started + WINDOW,
    ) else {
        return Err(Rejection::Time);
    };
    let stored = basis.latest(draft.routing_keys.as_deref()).await;
    let now = now();
    if draft.valid_until <= now {
        return Err(Rejection::Time);
    }
    match stored {
        Ok(Some(stored)) if fresh(shown, now) && fresh(stored, now) && shown <= stored => Ok(()),
        _ => Err(Rejection::Basis),
    }
}

pub struct Proxy {
    basis: Box<dyn Basis>,
    max_age: Duration,
    client: HttpClient,
    target: Uri,
    secret: Vec<u8>,
}

pub fn host(parts: &Parts) -> Option<&str> {
    let header = parts.headers.get(header::HOST);
    header
        .and_then(|host| host.to_str().ok())
        .or_else(|| parts.uri.authority().map(http::uri::Authority::as_str))
        .filter(|host| !host.is_empty())
}

pub(crate) fn same_origin(parts: &Parts) -> bool {
    let mut origins = parts.headers.get_all(header::ORIGIN).iter();
    let (Some(origin), None) = (origins.next(), origins.next()) else {
        return false;
    };
    let Some((scheme, rest)) = origin.to_str().ok().and_then(|text| text.split_once("://")) else {
        return false;
    };
    let known = ["http", "https"]
        .iter()
        .any(|known| scheme.eq_ignore_ascii_case(known));
    known && rest.split(['/', '?', '#']).next() == host(parts)
}

pub(crate) fn is_json(headers: &HeaderMap) -> bool {
    let media = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .unwrap_or_default();
    media.trim().eq_ignore_ascii_case("application/json")
}

impl Proxy {
    pub fn new(
        upstream: &str,
        secret: Vec<u8>,
        max_age: Duration,
        basis: Box<dyn Basis>,
    ) -> Result<Self> {
        Ok(Self {
            basis,
            max_age,
            client: httpclient::new()?,
            target: format!("{upstream}{PATH}").parse()?,
            secret,
        })
    }

    pub async fn handle(&self, parts: &Parts, body: Body, user: &str) -> Response {
        if !is_json(&parts.headers) {
            let title = "Content-Type must be application/json";
            return problem(415, "unsupported_media_type", title, None);
        }
        if !same_origin(parts) {
            let title = "A matching Origin is required";
            return problem(403, "invalid_origin", title, None);
        }
        let body = match read_body(body, MAX_BODY, BODY_TIMEOUT).await {
            Ok(body) => body,
            Err(BodyError::TooLarge) => {
                return problem(413, "payload_too_large", "Payload exceeds 64 KiB", None);
            }
            Err(BodyError::Interrupted) => {
                let title = "The request could not be processed";
                return problem(400, "bad_request", title, None);
            }
        };
        let Ok(draft) = parse_dashboard(&body) else {
            let title = "The body does not match the instruction contract";
            return problem(422, "invalid_body", title, None);
        };
        if let Err(rejection) = verify(&draft, &*self.basis, self.max_age, Utc::now).await {
            return rejection.response();
        }
        let instruction_id = draft.id;
        let reply = tokio::time::timeout(SUBMIT_TIMEOUT, self.forward(body)).await;
        let (status, data) = match reply.context("timed out").flatten() {
            Ok(reply) => reply,
            Err(error) => {
                tracing::warn!(
                    user,
                    instruction_id,
                    error = format!("{error:#}"),
                    "instruction submit upstream failed"
                );
                let title = "Instruction API unavailable";
                return problem(502, "upstream_unavailable", title, None);
            }
        };
        let upstream_status = status.as_u16();
        if status.is_server_error() {
            tracing::warn!(
                user,
                instruction_id,
                upstream_status,
                "instruction submitted"
            );
        } else {
            tracing::info!(
                user,
                instruction_id,
                upstream_status,
                "instruction submitted"
            );
        }
        let media = if upstream_status >= 400 {
            PROBLEM
        } else {
            "application/json"
        };
        (status, [(header::CONTENT_TYPE, media)], data).into_response()
    }

    async fn forward(&self, body: Bytes) -> Result<(StatusCode, Bytes)> {
        let timestamp = Utc::now().timestamp();
        let signature = sign(&self.secret, timestamp, "POST", PATH, &body);
        let request = Request::post(self.target.clone())
            .header(header::CONTENT_TYPE, "application/json")
            .header("X-Jammy-Key-Id", "dashboard")
            .header("X-Jammy-Timestamp", timestamp)
            .header("X-Jammy-Signature", signature)
            .body(Full::new(body))?;
        let response = self.client.request(request).await?;
        let status = response.status();
        let data = response.into_body().collect().await?.to_bytes();
        serde_json::from_slice::<IgnoredAny>(&data).context("upstream returned a non-JSON body")?;
        Ok((status, data))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering::SeqCst};

    use serde_json::json;

    use super::*;

    struct Fake<'a> {
        stored: Option<i64>,
        lookup: i64,
        clock: &'a AtomicI64,
    }

    #[async_trait]
    impl Basis for Fake<'_> {
        async fn latest(&self, keys: Option<&[String]>) -> Result<Option<DateTime<Utc>>> {
            assert_eq!(keys, Some(&["solar-a".to_owned()][..]));
            self.clock.fetch_add(self.lookup, SeqCst);
            let stored = self.stored.context("refused")?;
            Ok((stored != i64::MIN).then(|| at(stored)))
        }
    }

    fn at(second: i64) -> DateTime<Utc> {
        let start: DateTime<Utc> = "2026-11-30T04:00:00Z".parse().unwrap();
        start + TimeDelta::seconds(second)
    }

    async fn check(
        valid_until: i64,
        shown: Option<i64>,
        stored: Option<i64>,
        lookup: i64,
        max_age: u64,
    ) -> Result<(), Rejection> {
        let mut body = json!({
            "instruction_id": "draft", "target_reduction_kw": "1.000",
            "valid_from": at(-3600), "valid_until": at(valid_until),
            "VALID_UNTIL": at(600), "routing_keys": ["solar-a"], "ROUTING_KEYS": ["solar-b"],
        });
        if let Some(shown) = shown {
            body["basis_as_of"] = json!(at(shown));
        }
        let draft = parse_dashboard(body.to_string().as_bytes()).unwrap();
        let clock = AtomicI64::new(0);
        let basis = Fake {
            stored,
            lookup,
            clock: &clock,
        };
        let max_age = Duration::from_secs(max_age);
        verify(&draft, &basis, max_age, || at(clock.load(SeqCst))).await
    }

    #[tokio::test]
    async fn accepts_only_a_current_window_and_a_verified_basis() {
        use Rejection::{Basis, Time};
        for (valid_until, shown, stored, lookup, max_age, want) in [
            (600, Some(0), Some(0), 0, 60, Ok(())),
            (900, Some(0), Some(0), 0, 60, Ok(())),
            (901, Some(0), Some(0), 0, 60, Err(Time)),
            (0, Some(0), Some(0), 0, 60, Err(Time)),
            (600, None, Some(0), 0, 60, Err(Time)),
            (600, Some(300), Some(300), 0, 60, Ok(())),
            (600, Some(301), Some(301), 0, 60, Err(Time)),
            (600, Some(-60), Some(0), 0, 60, Ok(())),
            (600, Some(-61), Some(0), 0, 60, Err(Time)),
            (600, Some(-900), Some(0), 0, 1800, Ok(())),
            (600, Some(-901), Some(0), 0, 1800, Err(Time)),
            (600, Some(0), Some(0), 600, 1800, Err(Time)),
            (600, Some(0), Some(0), 61, 60, Err(Basis)),
            (600, Some(0), Some(-1), 0, 60, Err(Basis)),
            (600, Some(0), Some(i64::MIN), 0, 60, Err(Basis)),
            (600, Some(0), None, 0, 60, Err(Basis)),
        ] {
            let got = check(valid_until, shown, stored, lookup, max_age).await;
            assert_eq!(got, want, "{valid_until} {shown:?} {stored:?} {lookup}");
        }
    }
}

use std::time::Duration;

use anyhow::{Context, Result};
use axum::body::Body;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use http::request::Parts;
use http::{HeaderMap, Request, StatusCode, Uri, header};
use http_body_util::{BodyExt, Full};
use jammy_common::hmacauth::sign;
use jammy_common::httpclient::{self, HttpClient};
use jammy_common::httpserver::{BodyError, read_body};
use jammy_common::instruction;
use serde::de::IgnoredAny;
use serde_json::Value;

use crate::app::{PROBLEM, problem};

const PATH: &str = "/v1/instructions";
const MAX_BODY: usize = 64 * 1024;
const BODY_TIMEOUT: Duration = Duration::from_secs(5);
const SUBMIT_TIMEOUT: Duration = Duration::from_secs(5);

pub struct Proxy {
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

fn same_origin(parts: &Parts) -> bool {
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

fn is_json(headers: &HeaderMap) -> bool {
    let media = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .unwrap_or_default();
    media.trim().eq_ignore_ascii_case("application/json")
}

impl Proxy {
    pub fn new(upstream: &str, secret: Vec<u8>) -> Result<Self> {
        Ok(Self {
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
        if instruction::validate_dashboard(&body).is_err() {
            let title = "The body does not match the instruction contract";
            return problem(422, "invalid_body", title, None);
        }
        let draft: Value = serde_json::from_slice(&body).unwrap_or_default();
        let instruction_id = draft["instruction_id"].as_str().unwrap_or_default();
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
        let timestamp = chrono::Utc::now().timestamp();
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

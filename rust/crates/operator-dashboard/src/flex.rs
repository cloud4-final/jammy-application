use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::body::Body;
use axum::response::Response;
use bytes::Bytes;
use deadpool_postgres::Pool;
use http::{Request, header, request::Parts};
use http_body_util::{BodyExt, Full, Limited};
use jammy_common::httpclient::{self, HttpClient};
use jammy_common::httpserver::{BodyError, read_body};
use jammy_common::leasefence::{Fence, FenceError};
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::app::{json_response, problem};
use crate::settings::FlexSettings;
use crate::submit::{is_json, same_origin};

const MAX_COMMAND: usize = 4096;
const MAX_RESULT: usize = 64 * 1024;

pub struct Flex {
    settings: FlexSettings,
    client: HttpClient,
    slots: Semaphore,
    fence: Fence,
}

impl Flex {
    pub fn new(settings: FlexSettings) -> Result<Self> {
        let fence = Fence::new(&settings.site_id, Duration::from_secs(10));
        Ok(Self {
            settings,
            client: httpclient::new()?,
            slots: Semaphore::new(4),
            fence,
        })
    }

    pub async fn handle(&self, pool: &Pool, parts: &Parts, body: Body, operator: &str) -> Response {
        if !is_json(&parts.headers) || !same_origin(parts) {
            return problem(
                403,
                "invalid_origin",
                "A same-origin JSON request is required",
                None,
            );
        }
        let Ok(_permit) = self.slots.try_acquire() else {
            return problem(503, "scheduling_busy", "Scheduling is busy", None);
        };
        let raw = match read_body(body, MAX_COMMAND, Duration::from_secs(3)).await {
            Ok(raw) => raw,
            Err(BodyError::TooLarge) => {
                return problem(
                    413,
                    "payload_too_large",
                    "Scheduling request is too large",
                    None,
                );
            }
            Err(BodyError::Interrupted) => {
                return problem(
                    400,
                    "bad_request",
                    "Scheduling request was interrupted",
                    None,
                );
            }
        };
        let Ok(command) = serde_json::from_slice::<Value>(&raw) else {
            return problem(400, "bad_request", "Invalid scheduling JSON", None);
        };
        let operation = command.get("operation").and_then(Value::as_str);
        if !matches!(operation, Some("approve" | "status")) || command.get("operator").is_some() {
            return problem(
                422,
                "invalid_scheduling_request",
                "Invalid scheduling operation",
                None,
            );
        }
        if operation == Some("approve") {
            let active = tokio::time::timeout(Duration::from_secs(2), async {
                let db = pool
                    .get()
                    .await
                    .context("no operator database connection")?;
                let primary: bool = db
                    .query_one("SELECT NOT pg_is_in_recovery()", &[])
                    .await?
                    .get(0);
                if !primary {
                    return Ok::<_, anyhow::Error>(false);
                }
                match self.fence.recheck(&db).await {
                    Ok(()) => Ok(true),
                    Err(FenceError::Fenced) => Ok(false),
                    Err(error) => Err(error.into()),
                }
            })
            .await;
            match active {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => {
                    return problem(
                        409,
                        "site_fenced",
                        "The site cannot accept scheduling approvals",
                        None,
                    );
                }
                _ => {
                    return problem(
                        503,
                        "lease_unavailable",
                        "Could not verify the active site",
                        None,
                    );
                }
            }
        }

        let call = self.forward(json!({"operator": operator, "command": command}));
        if let Ok(Ok((status, value))) = tokio::time::timeout(Duration::from_secs(12), call).await {
            tracing::info!(operator, operation, status, "flex scheduling");
            return json_response(status, "application/json", &value);
        }
        problem(
            502,
            "scheduling_unavailable",
            "Scheduling bridge unavailable",
            None,
        )
    }

    async fn forward(&self, payload: Value) -> Result<(u16, Value)> {
        let token = tokio::fs::read_to_string(&self.settings.token_file).await?;
        let token = token.trim();
        ensure!(
            token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid bridge credential"
        );
        let request = Request::post(format!("{}/v1/schedules", self.settings.origin))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Full::new(Bytes::from(serde_json::to_vec(&payload)?)))?;
        let response = self.client.request(request).await?;
        let status = response.status().as_u16();
        ensure!(
            matches!(status, 200 | 400 | 404 | 409 | 422 | 502 | 503),
            "unexpected bridge response"
        );
        let data = Limited::new(response.into_body(), MAX_RESULT)
            .collect()
            .await
            .map_err(|_| anyhow::anyhow!("invalid bridge response body"))?
            .to_bytes();
        Ok((status, serde_json::from_slice(&data)?))
    }
}

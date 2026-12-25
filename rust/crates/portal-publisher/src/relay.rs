use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::Router;
use axum::extract::{Path, State};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use bytes::Bytes;
use http::{StatusCode, header};
use jammy_s3::JSON;
use tokio::sync::OnceCell;
use tokio::time::timeout;

use crate::aws::{Connect, Store};

const READ_TIMEOUT: Duration = Duration::from_secs(10);

pub struct Relay {
    connect: Box<dyn Connect>,
    prefix: String,
    store: OnceCell<Arc<dyn Store>>,
}

fn is_view(name: &str) -> bool {
    let is_tenant = |tenant: &str| {
        tenant.starts_with(|first: char| first.is_ascii_alphanumeric())
            && tenant
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    };
    let is_minute = |file: &str| {
        file.strip_suffix(".json").is_some_and(|minute| {
            minute.len() == 12 && minute.bytes().all(|byte| byte.is_ascii_digit())
        })
    };
    match name.split('/').collect::<Vec<_>>()[..] {
        [tenant, "latest.json"] => is_tenant(tenant),
        [tenant, "1m", file] => is_tenant(tenant) && is_minute(file),
        _ => false,
    }
}

impl Relay {
    pub fn new(connect: Box<dyn Connect>, prefix: &str) -> Self {
        Self {
            connect,
            prefix: prefix.to_owned(),
            store: OnceCell::new(),
        }
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/views/{*name}", get(view))
            .with_state(Arc::new(self))
    }

    async fn read(&self, name: &str) -> Result<Option<Bytes>> {
        let store = self
            .store
            .get_or_try_init(|| self.connect.connect())
            .await?;
        let object = store.get(&format!("{}{name}", self.prefix)).await?;
        Ok(object.map(|(_, body)| body))
    }
}

async fn view(State(relay): State<Arc<Relay>>, Path(name): Path<String>) -> Response {
    if !is_view(&name) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let read = tokio::spawn({
        let name = name.clone();
        async move { timeout(READ_TIMEOUT, relay.read(&name)).await }
    });
    let result = read.await.context("AWS portal read stopped");
    let result = result.and_then(|read| read.context("AWS portal read timed out")?);
    match result {
        Ok(Some(body)) => ([(header::CONTENT_TYPE, JSON)], body).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            tracing::warn!(name, error = format!("{error:#}"), "AWS portal read failed");
            StatusCode::BAD_GATEWAY.into_response()
        }
    }
}

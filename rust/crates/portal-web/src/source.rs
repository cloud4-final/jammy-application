use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use http::{Request, StatusCode, Uri};
use http_body_util::{BodyExt, Full, Limited};
use jammy_common::httpclient::HttpClient;
use jammy_s3::S3Error;
use tokio::io::AsyncReadExt;
use tokio::time::Instant;

use crate::{status::Status, view::Metering};

const READ_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_OBJECT: u64 = 1 << 20;
const STATUS_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_STATUS: usize = 8 << 10;
const PATIENCE: Duration = Duration::from_secs(2);
const PRIMARY_TIMEOUT: Duration = Duration::from_secs(1);
pub const PRIMARY_REST: Duration = Duration::from_secs(30);
const COPY_TIMEOUT: Duration = Duration::from_secs(2);
const COPY_ATTEMPTS: usize = 3;

#[async_trait]
pub trait Source: Send + Sync {
    fn patience(&self) -> Duration {
        PATIENCE
    }
    async fn read(&self, bucket: &str, key: &str) -> Result<Option<Vec<u8>>>;
    async fn list_report_objects(
        &self,
        _bucket: &str,
        _prefix: &str,
    ) -> Result<(Vec<String>, bool)> {
        bail!("report archive is not supported by this source");
    }
}

#[async_trait]
impl Source for aws_sdk_s3::Client {
    async fn read(&self, bucket: &str, key: &str) -> Result<Option<Vec<u8>>> {
        let read = async {
            let object = match self.get_object().bucket(bucket).key(key).send().await {
                Ok(object) => object,
                Err(error) => {
                    let error = S3Error::from(error);
                    return match error.code.as_deref() {
                        Some("NoSuchKey" | "NotFound") => Ok(None),
                        _ => Err(error.into()),
                    };
                }
            };
            let mut data = Vec::new();
            let mut body = object.body.into_async_read().take(MAX_OBJECT + 1);
            body.read_to_end(&mut data).await?;
            if data.len() as u64 > MAX_OBJECT {
                bail!("portal object too large");
            }
            Ok(Some(data))
        };
        tokio::time::timeout(READ_TIMEOUT, read)
            .await
            .context("object read timed out")?
    }

    async fn list_report_objects(&self, bucket: &str, prefix: &str) -> Result<(Vec<String>, bool)> {
        let list = self
            .list_objects_v2()
            .bucket(bucket)
            .prefix(prefix)
            .max_keys(100)
            .delimiter("/");
        let result = tokio::time::timeout(READ_TIMEOUT, list.send())
            .await
            .context("report archive list timed out")??;
        let keys = result
            .contents()
            .iter()
            .filter_map(|item| item.key().map(str::to_owned))
            .collect();
        Ok((keys, result.is_truncated().unwrap_or(false)))
    }
}

pub struct Copied {
    pub primary: Arc<dyn Source>,
    pub client: HttpClient,
    pub origin: String,
    pub bucket: String,
    pub prefix: String,
    pub rest: Mutex<Option<Instant>>,
}

fn is_metering_view(name: &str) -> bool {
    let mut parts = name.split('/');
    let Some(tenant) = parts.next() else {
        return false;
    };
    if !tenant.starts_with(|first: char| first.is_ascii_alphanumeric())
        || !tenant
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    {
        return false;
    }
    match (parts.next(), parts.next(), parts.next()) {
        (Some("latest.json"), None, None) => true,
        (Some("1m"), Some(file), None) => file.strip_suffix(".json").is_some_and(|minute| {
            minute.len() == 12 && minute.bytes().all(|byte| byte.is_ascii_digit())
        }),
        _ => false,
    }
}

impl Copied {
    fn resting(&self) -> bool {
        let rest = self.rest.lock().unwrap_or_else(PoisonError::into_inner);
        rest.is_some_and(|until| Instant::now() < until)
    }

    fn failed(&self) -> bool {
        let mut rest = self.rest.lock().unwrap_or_else(PoisonError::into_inner);
        rest.replace(Instant::now() + PRIMARY_REST).is_none()
    }

    fn recovered(&self) -> bool {
        let mut rest = self.rest.lock().unwrap_or_else(PoisonError::into_inner);
        rest.take_if(|until| *until <= Instant::now()).is_some()
    }

    async fn first(&self, bucket: &str, key: &str) -> Result<Option<Vec<u8>>> {
        if self.resting() {
            bail!("portal storage is resting after a failure");
        }
        let result = tokio::time::timeout(PRIMARY_TIMEOUT, self.primary.read(bucket, key)).await;
        let result = result.context("object read timed out").flatten();
        match &result {
            Ok(_) if self.recovered() => tracing::info!("portal storage is back"),
            Ok(_) => {}
            Err(error) => {
                if self.failed() {
                    tracing::warn!(
                        error = format!("{error:#}"),
                        "portal storage failed, reading the AWS copy"
                    );
                }
            }
        }
        result
    }

    async fn copy(&self, name: &str) -> Result<Option<Vec<u8>>> {
        let mut result = self.fetch(name).await;
        for _ in 1..COPY_ATTEMPTS {
            if result.is_ok() {
                break;
            }
            result = self.fetch(name).await;
        }
        result
    }

    async fn fetch(&self, name: &str) -> Result<Option<Vec<u8>>> {
        let url = format!("{}/views/{name}", self.origin);
        let request = Request::get(url).body(Full::default())?;
        let fetch = async {
            let response = self.client.request(request).await?;
            match response.status() {
                StatusCode::OK => {}
                StatusCode::NOT_FOUND => return Ok(None),
                status => bail!("portal copy returned {}", status.as_u16()),
            }
            let body = Limited::new(response.into_body(), MAX_OBJECT as usize);
            match body.collect().await {
                Ok(body) => Ok(Some(body.to_bytes().into())),
                Err(error) => bail!("read portal copy: {error}"),
            }
        };
        tokio::time::timeout(COPY_TIMEOUT, fetch)
            .await
            .context("portal copy timed out")?
    }
}

#[async_trait]
impl Source for Copied {
    fn patience(&self) -> Duration {
        PRIMARY_TIMEOUT + COPY_TIMEOUT * COPY_ATTEMPTS as u32 + Duration::from_secs(1)
    }

    async fn read(&self, bucket: &str, key: &str) -> Result<Option<Vec<u8>>> {
        let name = key
            .strip_prefix(&self.prefix)
            .filter(|name| bucket == self.bucket && is_metering_view(name));
        let Some(name) = name else {
            return self.primary.read(bucket, key).await;
        };
        match self.first(bucket, key).await {
            Ok(Some(data)) => Ok(Some(data)),
            Ok(None) => self.copy(name).await,
            Err(error) => self.copy(name).await.context(format!("{error:#}")),
        }
    }

    async fn list_report_objects(&self, bucket: &str, prefix: &str) -> Result<(Vec<String>, bool)> {
        self.primary.list_report_objects(bucket, prefix).await
    }
}

#[async_trait]
pub trait PublicStatus: Send + Sync {
    async fn fetch(&self) -> Result<Bytes>;
}

pub struct Stored {
    pub source: aws_sdk_s3::Client,
    pub bucket: String,
    pub key: String,
}

#[async_trait]
impl PublicStatus for Stored {
    async fn fetch(&self) -> Result<Bytes> {
        let data = self.source.read(&self.bucket, &self.key).await?;
        Ok(data.context("public status object is missing")?.into())
    }
}

pub struct Upstream {
    pub client: HttpClient,
    pub url: Uri,
}

#[async_trait]
impl PublicStatus for Upstream {
    async fn fetch(&self) -> Result<Bytes> {
        let request = Request::get(self.url.clone()).body(Full::default())?;
        let fetch = async {
            let response = self.client.request(request).await?;
            if response.status() != StatusCode::OK {
                bail!(
                    "public status upstream returned {}",
                    response.status().as_u16()
                );
            }
            let body = Limited::new(response.into_body(), MAX_STATUS)
                .collect()
                .await;
            match body {
                Ok(body) => Ok(body.to_bytes()),
                Err(error) => bail!("read public status: {error}"),
            }
        };
        tokio::time::timeout(STATUS_TIMEOUT, fetch)
            .await
            .context("public status timed out")?
    }
}

pub struct MeteringStatus {
    pub source: Arc<dyn Source>,
    pub bucket: String,
    pub key: String,
    pub tenant: String,
    pub now: fn() -> DateTime<Utc>,
}

#[async_trait]
impl PublicStatus for MeteringStatus {
    async fn fetch(&self) -> Result<Bytes> {
        let raw = tokio::time::timeout(STATUS_TIMEOUT, self.source.read(&self.bucket, &self.key))
            .await
            .context("public metering probe timed out")??;
        let view: Option<Metering> = raw
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()
            .context("public metering probe received invalid data")?;
        if view
            .as_ref()
            .is_some_and(|view| view.tenant_id != self.tenant)
        {
            bail!("public metering probe tenant does not match");
        }
        let status = Status::from_metering(view.as_ref(), (self.now)());
        Ok(serde_json::to_vec(&status)?.into())
    }
}

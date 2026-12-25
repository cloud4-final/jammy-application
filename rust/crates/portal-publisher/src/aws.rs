use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_s3::primitives::ByteStream;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{StreamExt, stream};
use jammy_common::timefmt::rfc3339;
use jammy_s3::{Endpoint, JSON, S3Error};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tokio::time::{Instant, timeout_at};

use crate::publish::TenantView;
use crate::settings::AwsSettings;

pub const UPLOAD_TIMEOUT: Duration = Duration::from_secs(20);
const TENANT_TIMEOUT: Duration = Duration::from_secs(4);
const WORKERS: usize = 8;
pub const ATTEMPTS: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Put {
    Done,
    Exists,
    Conflict,
}

#[async_trait]
pub trait Store: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<(String, Bytes)>>;
    async fn put(&self, key: &str, etag: Option<&str>, body: Bytes, media: &str) -> Result<Put>;
    async fn epoch(&self) -> Result<i64>;
}

#[async_trait]
pub trait Connect: Send + Sync {
    async fn connect(&self) -> Result<Arc<dyn Store>>;
}

pub struct Aws {
    pub s3: aws_sdk_s3::Client,
    dynamo: aws_sdk_dynamodb::Client,
    settings: AwsSettings,
}

fn number(item: Option<&AttributeValue>) -> i64 {
    item.and_then(|value| value.as_n().ok())
        .and_then(|text| text.parse().ok())
        .unwrap_or_default()
}

impl Aws {
    pub async fn connect(settings: &AwsSettings) -> Result<Self> {
        let known = matches!(settings.holder.as_str(), "A" | "B");
        if settings.profile.is_empty() || settings.table.is_empty() || !known {
            bail!("AWS portal publishing requires a profile, lease table and holder A or B");
        }
        let sdk = jammy_s3::profile(&settings.profile, &settings.region).await?;
        let mut dynamo = aws_sdk_dynamodb::config::Builder::from(&sdk);
        dynamo.set_endpoint_url(None);
        let s3 = Endpoint {
            url: None,
            path_style: false,
            retry: true,
        };
        let mut s3 = jammy_s3::build(&sdk, s3).config().to_builder();
        s3.set_endpoint_url(None);
        Ok(Self {
            s3: aws_sdk_s3::Client::from_conf(s3.build()),
            dynamo: aws_sdk_dynamodb::Client::from_conf(dynamo.build()),
            settings: settings.clone(),
        })
    }
}

#[async_trait]
impl Store for Aws {
    async fn get(&self, key: &str) -> Result<Option<(String, Bytes)>> {
        let call = self.s3.get_object().bucket(&self.settings.bucket).key(key);
        let object = match call.send().await.map_err(S3Error::from) {
            Ok(object) => object,
            Err(error) if error.status == Some(404) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let etag = object.e_tag.unwrap_or_default();
        Ok(Some((etag, object.body.collect().await?.into_bytes())))
    }

    async fn put(&self, key: &str, etag: Option<&str>, body: Bytes, media: &str) -> Result<Put> {
        let call = self
            .s3
            .put_object()
            .bucket(&self.settings.bucket)
            .key(key)
            .content_type(media)
            .body(ByteStream::from(body));
        let call = match etag {
            Some(etag) => call.if_match(etag),
            None => call.if_none_match("*"),
        };
        match call.send().await.map_err(S3Error::from) {
            Ok(_) => Ok(Put::Done),
            Err(error) if error.status == Some(412) => Ok(Put::Exists),
            Err(error) if error.status == Some(409) => Ok(Put::Conflict),
            Err(error) => Err(error.into()),
        }
    }

    async fn epoch(&self) -> Result<i64> {
        let output = self
            .dynamo
            .get_item()
            .table_name(&self.settings.table)
            .key("lease_id", AttributeValue::S("db-primary".into()))
            .consistent_read(true)
            .send()
            .await?;
        let item = output.item.unwrap_or_default();
        let holder = item.get("holder").and_then(|holder| holder.as_s().ok());
        let expired = number(item.get("expires_at")) <= Utc::now().timestamp();
        if holder != Some(&self.settings.holder) || expired {
            return Ok(0);
        }
        match number(item.get("epoch")) {
            epoch if epoch > 0 => Ok(epoch),
            _ => bail!("invalid portal lease epoch"),
        }
    }
}

#[async_trait]
impl Connect for AwsSettings {
    async fn connect(&self) -> Result<Arc<dyn Store>> {
        Ok(Arc::new(Aws::connect(self).await?))
    }
}

pub struct Target {
    connect: Box<dyn Connect>,
    store: Option<Arc<dyn Store>>,
    pub prefix: String,
}

#[derive(Debug, thiserror::Error)]
#[error("{error:#}")]
pub struct UploadError {
    pub error: anyhow::Error,
    pub failed: Option<HashSet<String>>,
}

impl From<anyhow::Error> for UploadError {
    fn from(error: anyhow::Error) -> Self {
        Self {
            error,
            failed: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Uploaded {
    Ok,
    Skipped,
}

#[derive(Clone, Copy)]
struct Mark {
    epoch: i64,
    as_of: DateTime<Utc>,
}

#[derive(Serialize)]
struct Marked<'a> {
    #[serde(flatten)]
    view: &'a TenantView,
    epoch: i64,
    as_of: String,
}

#[derive(Default, Deserialize)]
pub struct Watermark {
    #[serde(default)]
    pub epoch: i64,
    #[serde(default)]
    pub as_of: DateTime<Utc>,
}

struct Latest {
    etag: String,
    mark: Watermark,
    body: Bytes,
}

async fn read_latest(store: &dyn Store, key: &str) -> Result<Option<Latest>> {
    let Some((etag, body)) = store.get(key).await? else {
        return Ok(None);
    };
    let mark: Watermark = serde_json::from_slice(&body)?;
    if etag.is_empty() || mark.epoch <= 0 || mark.as_of == DateTime::<Utc>::default() {
        bail!("invalid watermark for {key}");
    }
    Ok(Some(Latest { etag, mark, body }))
}

fn claimed(current: &[u8], epoch: i64) -> Result<Bytes> {
    let mut view: BTreeMap<String, Box<RawValue>> = serde_json::from_slice(current)?;
    view.insert("epoch".into(), serde_json::value::to_raw_value(&epoch)?);
    Ok(serde_json::to_vec(&view)?.into())
}

async fn publish_tenant(store: &dyn Store, key: &str, mark: Mark, body: Bytes) -> Result<bool> {
    let latest = format!("{key}/latest.json");
    let history = format!("{key}/1m/{}.json", mark.as_of.format("%Y%m%d%H%M"));
    for _ in 0..ATTEMPTS {
        let current = read_latest(store, &latest).await?;
        let previous = current
            .as_ref()
            .map(|latest| (latest.mark.epoch, latest.mark.as_of));
        if previous.is_some_and(|previous| (mark.epoch, mark.as_of) < previous) {
            return Ok(false);
        }
        if store.epoch().await? != mark.epoch {
            return Ok(false);
        }
        let etag = current.as_ref().map(|latest| latest.etag.as_str());
        if let Some(newer) = current
            .as_ref()
            .filter(|latest| mark.as_of < latest.mark.as_of)
        {
            let claim = claimed(&newer.body, mark.epoch)?;
            match store.put(&latest, etag, claim, JSON).await? {
                Put::Done => return Ok(false),
                Put::Exists | Put::Conflict => continue,
            }
        }
        if store.put(&latest, etag, body.clone(), JSON).await? != Put::Done {
            continue;
        }
        if store.epoch().await? != mark.epoch {
            return Ok(false);
        }
        match store.put(&history, None, body.clone(), JSON).await? {
            Put::Done | Put::Exists => return Ok(true),
            Put::Conflict => {}
        }
    }
    bail!("portal latest conditional write exhausted retries")
}

impl Target {
    pub fn new(connect: Box<dyn Connect>, prefix: &str) -> Self {
        Self {
            connect,
            store: None,
            prefix: prefix.to_owned(),
        }
    }

    pub async fn store(&mut self) -> Result<Arc<dyn Store>> {
        if let Some(store) = &self.store {
            return Ok(store.clone());
        }
        let store = self.connect.connect().await?;
        Ok(self.store.insert(store).clone())
    }

    pub async fn upload(
        &mut self,
        tenants: &[&TenantView],
        minute: DateTime<Utc>,
        deadline: Instant,
    ) -> Result<Uploaded, UploadError> {
        let ready = async {
            let store = self.store().await?;
            let epoch = store.epoch().await?;
            Ok::<_, anyhow::Error>((store, epoch))
        };
        let (store, epoch) = timeout_at(deadline, ready)
            .await
            .context("AWS portal lease check timed out")
            .flatten()?;
        if epoch == 0 {
            return Ok(Uploaded::Skipped);
        }
        let mark = Mark {
            epoch,
            as_of: minute,
        };
        let results: Vec<(&str, Result<bool>)> = stream::iter(tenants)
            .map(|tenant| async {
                let id = tenant.tenant_id.as_str();
                let deadline = deadline.min(Instant::now() + TENANT_TIMEOUT);
                let publish = async {
                    let body = serde_json::to_vec(&Marked {
                        view: tenant,
                        epoch,
                        as_of: rfc3339(&minute),
                    })?;
                    let key = format!("{}{id}", self.prefix);
                    publish_tenant(&*store, &key, mark, body.into()).await
                };
                let result = timeout_at(deadline, publish).await;
                let result = result.context("AWS portal upload timed out").flatten();
                (id, result.with_context(|| format!("tenant {id}")))
            })
            .buffer_unordered(WORKERS)
            .collect()
            .await;
        let mut failure: Option<UploadError> = None;
        let mut uploaded = Uploaded::Ok;
        for (tenant, result) in results {
            match result {
                Ok(true) => {}
                Ok(false) => uploaded = Uploaded::Skipped,
                Err(error) => {
                    let failure = failure.get_or_insert_with(|| error.into());
                    let failed = failure.failed.get_or_insert_default();
                    failed.insert(tenant.to_owned());
                }
            }
        }
        failure.map_or(Ok(uploaded), Err)
    }
}

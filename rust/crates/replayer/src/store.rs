use anyhow::{Context as _, Result, bail};
use async_nats::jetstream::context::{GetStreamError, GetStreamErrorKind};
use async_nats::jetstream::kv::{Config, Store};
use async_nats::jetstream::stream::{RetentionPolicy, StorageType, Stream};
use async_nats::jetstream::{Context, ErrorCode};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Receipt {
    pub seq: u64,
    pub batch_id: String,
    pub events: usize,
    pub target: String,
    pub received_at_ms: i64,
    pub posted_at_ms: i64,
    pub duplicate: bool,
    pub accepted: Option<i64>,
    pub rejected: Option<i64>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub source_sha256: String,
}

fn missing(error: &GetStreamError) -> bool {
    matches!(error.kind(), GetStreamErrorKind::JetStream(api)
        if api.error_code() == ErrorCode::STREAM_NOT_FOUND)
}

pub async fn receipts(jetstream: &Context, bucket: &str) -> Result<Option<Store>> {
    let found = match jetstream.get_key_value(bucket).await {
        Ok(store) => return Ok(Some(store)),
        Err(error) => error,
    };
    let source = std::error::Error::source(&found);
    match source.and_then(|source| source.downcast_ref::<GetStreamError>()) {
        Some(error) if missing(error) => Ok(None),
        _ => Err(found).with_context(|| format!("receipt bucket {bucket}")),
    }
}

pub async fn open(jetstream: &Context, name: &str, bucket: &str) -> Result<(Stream, Store)> {
    let stream = jetstream
        .get_stream(name)
        .await
        .with_context(|| format!("stream {name}"))?;
    let config = &stream.cached_info().config;
    if config.retention != RetentionPolicy::Limits {
        bail!("stream {name} retention is not limits; an ACK could delete messages");
    }
    if let Some(store) = receipts(jetstream, bucket).await? {
        return Ok((stream, store));
    }
    let created = jetstream
        .create_key_value(Config {
            bucket: bucket.to_owned(),
            storage: StorageType::File,
            num_replicas: config.num_replicas,
            history: 1,
            ..Default::default()
        })
        .await
        .with_context(|| format!("receipt bucket {bucket}"))?;
    Ok((stream, created))
}

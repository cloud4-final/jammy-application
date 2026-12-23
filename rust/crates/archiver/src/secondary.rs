use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::context::{CreateStreamErrorKind, GetStreamErrorKind};
use async_nats::jetstream::stream::{
    self, Config, DiscardPolicy, RetentionPolicy, State, StorageType, Stream,
};
use async_nats::jetstream::{self, ErrorCode};
use async_nats::{Client, HeaderMap};
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use aws_sdk_s3::types::StorageClass;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use jammy_common::delivery::{Delivery, Replies, Verdict};
use jammy_common::obs::Metrics;
use jammy_common::problem::go_json;
use jammy_s3::{Bucket, Endpoint, Objects, PARQUET, Progress, S3Error, Source, bounded};
use prometheus::{Gauge, Histogram, IntCounter, IntCounterVec, IntGaugeVec};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::classify::caused_by;
use crate::pull::{Held, keep_alive, nak_delay, pause};
use crate::settings::SecondarySettings;

const ACK_WAIT: Duration = Duration::from_secs(60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const FETCH_WAIT: Duration = Duration::from_secs(1);
const REFRESH: Duration = Duration::from_secs(5);
const BUCKETS: [f64; 10] = [0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0];

#[derive(Debug, thiserror::Error)]
#[error("archive replica checksum or size differs: {0}")]
pub struct ReplicaContent(pub String);

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(default)]
pub struct ReplicaObject {
    pub key: String,
    pub size: i64,
    pub sha256: String,
    pub primary_etag: String,
}

pub struct Cache {
    limit: i64,
    size: i64,
    clock: u64,
    entries: BTreeMap<ReplicaObject, (u64, Bytes)>,
}

impl Cache {
    pub fn new(limit: i64) -> Self {
        Self {
            limit,
            size: 0,
            clock: 0,
            entries: BTreeMap::new(),
        }
    }

    pub fn get(&mut self, object: &ReplicaObject) -> Option<Bytes> {
        self.clock += 1;
        let (used, data) = self.entries.get_mut(object)?;
        *used = self.clock;
        Some(data.clone())
    }

    pub fn put(&mut self, object: &ReplicaObject, data: Bytes) {
        if object.size > self.limit || self.get(object).is_some() {
            return;
        }
        while self.size > self.limit - object.size {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, (used, _))| *used)
                .map(|(object, _)| object.clone());
            let Some(oldest) = oldest else { break };
            self.entries.remove(&oldest);
            self.size -= oldest.size;
        }
        self.size += object.size;
        self.entries.insert(object.clone(), (self.clock, data));
    }
}

#[derive(Clone)]
struct Instruments {
    uploads: IntCounterVec,
    cache_hits: IntCounter,
    duration: Histogram,
    backlog: IntGaugeVec,
    backlog_bytes: IntGaugeVec,
    oldest_age: Gauge,
}

pub struct Uploader {
    settings: SecondarySettings,
    primary: Bucket,
    target: aws_sdk_s3::Client,
    prefix: String,
    stage: PathBuf,
    client: Client,
    js: jetstream::Context,
    stream: Stream,
    consumer: PullConsumer,
    cache: Mutex<Cache>,
    instruments: Instruments,
}

fn stream_config(settings: &SecondarySettings, replicas: usize) -> Config {
    Config {
        name: settings.stream.clone(),
        subjects: vec![settings.subject.clone()],
        storage: StorageType::File,
        retention: RetentionPolicy::Limits,
        discard: DiscardPolicy::New,
        num_replicas: replicas,
        max_bytes: settings.max_bytes,
        ..Config::default()
    }
}

fn servers(client: &Client) -> usize {
    let info = client.server_info();
    let mut known: BTreeSet<String> = info.connect_urls.into_iter().collect();
    if known.is_empty() {
        known.insert(format!("{}:{}", info.host, info.port));
    }
    known.len()
}

async fn ensure_stream(
    client: &Client,
    js: &jetstream::Context,
    settings: &SecondarySettings,
) -> Result<Stream> {
    let existing = match js.get_stream(&settings.stream).await {
        Ok(stream) => Some(stream.cached_info().config.num_replicas),
        Err(error) => match error.kind() {
            GetStreamErrorKind::JetStream(api)
                if api.error_code() == ErrorCode::STREAM_NOT_FOUND =>
            {
                None
            }
            _ => return Err(error.into()),
        },
    };
    let created = js.create_or_update_stream(stream_config(settings, 3)).await;
    if let Err(error) = created {
        let code = match error.kind() {
            CreateStreamErrorKind::JetStream(api) => Some(api.error_code()),
            _ => None,
        };
        let single = match code {
            Some(ErrorCode::STREAM_REPLICAS_NOT_SUPPORTED) => true,
            Some(ErrorCode::CLUSTER_NO_PEERS) => servers(client) < 3,
            _ => false,
        };
        if !single || existing.is_some_and(|replicas| replicas != 1) {
            return Err(error.into());
        }
        js.create_or_update_stream(stream_config(settings, 1))
            .await?;
    }
    Ok(js.get_stream(&settings.stream).await?)
}

pub async fn target(settings: &SecondarySettings) -> Result<aws_sdk_s3::Client> {
    let config = jammy_s3::sdk(&settings.region, None, false).await?;
    Ok(jammy_s3::build(
        &config,
        Endpoint {
            url: settings.endpoint.clone(),
            path_style: settings.path_style,
            retry: false,
        },
    ))
}

pub fn failure(error: &anyhow::Error) -> (&'static str, bool) {
    if caused_by::<ReplicaContent>(error) {
        return ("failed", true);
    }
    let found = S3Error::find(error);
    let code = found.and_then(|found| found.code.as_deref());
    if matches!(
        code,
        Some("BadDigest" | "InvalidDigest" | "EntityTooLarge" | "KeyTooLongError")
    ) {
        return ("failed", true);
    }
    match found.and_then(|found| found.status) {
        Some(408 | 429) => ("retry", false),
        Some(400..500) => ("failed", false),
        _ => ("retry", false),
    }
}

impl Instruments {
    fn new(metrics: &Metrics, stream: &str) -> Result<Self> {
        let instruments = Self {
            uploads: metrics.counter(
                "jammy_archiver_secondary_uploads_total",
                "Secondary copies by result.",
                &["result"],
            )?,
            cache_hits: metrics
                .counter(
                    "jammy_archiver_secondary_cache_hits_total",
                    "Secondary copies served from memory.",
                    &[],
                )?
                .with_label_values::<&str>(&[]),
            duration: metrics
                .histogram(
                    "jammy_archiver_secondary_upload_seconds",
                    "Secondary copy duration.",
                    &BUCKETS,
                    &[],
                )?
                .with_label_values::<&str>(&[]),
            backlog: metrics.gauge_vec(
                "jammy_archiver_secondary_backlog_messages",
                "Secondary copies waiting.",
                &["stream_name"],
            )?,
            backlog_bytes: metrics.gauge_vec(
                "jammy_archiver_secondary_backlog_bytes",
                "Secondary backlog stream size.",
                &["stream_name"],
            )?,
            oldest_age: metrics
                .float_gauge_vec(
                    "jammy_archiver_secondary_oldest_age_seconds",
                    "Age of the oldest waiting copy.",
                    &["stream_name"],
                )?
                .with_label_values(&[stream]),
        };
        for result in ["ok", "retry", "failed", "skipped"] {
            instruments.uploads.with_label_values(&[result]);
        }
        Ok(instruments)
    }
}

pub struct Plan {
    pub settings: SecondarySettings,
    pub target: aws_sdk_s3::Client,
    pub primary: Bucket,
    pub prefix: String,
    pub stage: PathBuf,
    instruments: Instruments,
}

impl Plan {
    pub fn new(
        settings: SecondarySettings,
        target: aws_sdk_s3::Client,
        primary: Bucket,
        prefix: &str,
        stage: &Path,
        metrics: &Metrics,
    ) -> Result<Self> {
        Ok(Self {
            instruments: Instruments::new(metrics, &settings.stream)?,
            settings,
            target,
            primary,
            prefix: prefix.to_owned(),
            stage: stage.to_owned(),
        })
    }

    pub async fn start(&self, client: &Client) -> Result<Arc<Uploader>> {
        let js = jetstream::new(client.clone());
        let settings = self.settings.clone();
        let stream = ensure_stream(client, &js, &settings)
            .await
            .with_context(|| format!("configure secondary stream {}", settings.stream))?;
        let consumer = stream
            .create_consumer(pull::Config {
                durable_name: Some("archive-secondary".to_owned()),
                filter_subject: settings.subject.clone(),
                ack_policy: AckPolicy::Explicit,
                ack_wait: ACK_WAIT,
                max_deliver: -1,
                ..pull::Config::default()
            })
            .await
            .context("configure secondary consumer")?;
        let uploader = Uploader {
            cache: Mutex::new(Cache::new(settings.cache_bytes)),
            settings,
            primary: self.primary.clone(),
            target: self.target.clone(),
            prefix: self.prefix.clone(),
            stage: self.stage.clone(),
            client: client.clone(),
            js,
            consumer,
            instruments: self.instruments.clone(),
            stream,
        };
        uploader.observe(&uploader.stream.cached_info().state);
        Ok(Arc::new(uploader))
    }
}

impl Uploader {
    fn observe(&self, state: &State) {
        let stream = [self.settings.stream.as_str()];
        self.instruments
            .backlog
            .with_label_values(&stream)
            .set(state.messages as i64);
        self.instruments
            .backlog_bytes
            .with_label_values(&stream)
            .set(state.bytes as i64);
        let first = DateTime::<Utc>::from_timestamp(state.first_timestamp.unix_timestamp(), 0);
        let age = match first {
            Some(first) if state.messages > 0 => (Utc::now() - first).num_seconds().max(0),
            _ => 0,
        };
        self.instruments.oldest_age.set(age as f64);
    }

    async fn head(&self, key: &str) -> Result<HeadObjectOutput> {
        let call = self
            .primary
            .client
            .head_object()
            .bucket(&self.primary.name)
            .key(key)
            .send();
        bounded("HeadObject", call)
            .await
            .context("look up primary archive for secondary handoff")
    }

    pub async fn enqueue(&self, mut object: ReplicaObject, data: Option<&Path>) -> Result<()> {
        if object.primary_etag.is_empty() {
            object.primary_etag = self.head(&object.key).await?.e_tag.unwrap_or_default();
        }
        if let Some(path) = data
            && object.size <= self.settings.cache_bytes
        {
            match tokio::fs::read(path).await {
                Ok(data) => self
                    .cache
                    .lock()
                    .expect("secondary cache")
                    .put(&object, data.into()),
                Err(error) => tracing::warn!(
                    key = object.key,
                    error = %error,
                    "Secondary archive cache read failed"
                ),
            }
        }
        let mut id = Sha256::new();
        id.update(&object.key);
        id.update([0]);
        id.update(&object.sha256);
        let mut headers = HeaderMap::new();
        headers.insert("Nats-Msg-Id", hex::encode(id.finalize()));
        headers.insert("Nats-Expected-Stream", self.settings.stream.as_str());
        let publish = async {
            self.js
                .publish_with_headers(
                    self.settings.subject.clone(),
                    headers,
                    go_json(&object).into(),
                )
                .await?
                .await
        };
        timeout(REQUEST_TIMEOUT, publish)
            .await
            .context("publish secondary archive handoff")?
            .context("publish secondary archive handoff")?;
        Ok(())
    }

    pub async fn enqueue_recovered(&self, key: &str, sha256: &str) -> Result<()> {
        let head = self.head(key).await?;
        let object = ReplicaObject {
            key: key.to_owned(),
            size: head.content_length.unwrap_or_default(),
            sha256: sha256.to_owned(),
            primary_etag: head.e_tag.unwrap_or_default(),
        };
        self.enqueue(object, None).await
    }

    pub async fn run(self: Arc<Self>, stop: CancellationToken) {
        let mut workers = tokio::task::JoinSet::new();
        for _ in 0..self.settings.concurrency {
            workers.spawn(self.clone().work(stop.clone()));
        }
        while !stop.is_cancelled() {
            let refreshed = match timeout(REQUEST_TIMEOUT, self.refresh()).await {
                Ok(result) => result,
                Err(elapsed) => Err(elapsed.into()),
            };
            if let Err(error) = refreshed
                && !stop.is_cancelled()
            {
                tracing::warn!(
                    stream = self.settings.stream,
                    error = format!("{error:#}"),
                    "Secondary archive backlog refresh failed"
                );
            }
            pause(&stop, REFRESH).await;
        }
        while workers.join_next().await.is_some() {}
    }

    async fn next(&self) -> Result<Option<Delivery>> {
        let mut batch = self
            .consumer
            .batch()
            .max_messages(1)
            .expires(FETCH_WAIT)
            .messages()
            .await?;
        match batch.next().await {
            Some(Ok(message)) => Ok(Some(message.into())),
            Some(Err(error)) => bail!("{error}"),
            None => Ok(None),
        }
    }

    async fn work(self: Arc<Self>, stop: CancellationToken) {
        while !stop.is_cancelled() {
            match self.next().await {
                Ok(Some(delivery)) => {
                    tokio::select! {
                        () = self.process(delivery.into()) => {}
                        () = stop.cancelled() => {}
                    }
                }
                Ok(None) => {}
                Err(error) if stop.is_cancelled() => drop(error),
                Err(error) => {
                    tracing::warn!(
                        stream = self.settings.stream,
                        error = format!("{error:#}"),
                        "Secondary archive pull failed"
                    );
                    pause(&stop, FETCH_WAIT).await;
                }
            }
        }
    }

    pub async fn refresh(&self) -> Result<()> {
        let info = self.stream.get_info().await?;
        self.observe(&info.state);
        if info.state.messages == 0 {
            return Ok(());
        }
        let floor = self.consumer.get_info().await?.ack_floor.stream_sequence;
        if info.state.first_sequence <= floor {
            self.stream.purge().sequence(floor + 1).await?;
        }
        Ok(())
    }

    fn parse(&self, delivery: &Delivery) -> Result<ReplicaObject> {
        let object = serde_json::from_slice::<ReplicaObject>(&delivery.payload).ok();
        let valid = object.filter(|object| {
            object.sha256.len() == 64
                && hex::decode(&object.sha256).is_ok()
                && object.size > 0
                && object.size < i64::MAX
                && object.key != self.prefix
                && object.key.starts_with(&self.prefix)
        });
        valid.ok_or_else(|| ReplicaContent("invalid handoff record".to_owned()).into())
    }

    async fn copy(&self, message: &Held) -> Result<&'static str> {
        let object = self.parse(&message.delivery)?;
        let timer = self.instruments.duration.start_timer();
        let result = tokio::select! {
            result = timeout(UPLOAD_TIMEOUT, self.upload(&object)) => result,
            () = keep_alive(&self.client, std::slice::from_ref(message), ACK_WAIT) => {
                bail!("ack deadline keeper stopped")
            }
        };
        timer.observe_duration();
        result?
    }

    async fn acknowledge(&self, message: &Held, sequence: u64) -> Result<()> {
        let reply = message
            .delivery
            .reply
            .clone()
            .ok_or_else(|| anyhow!("message has no reply subject"))?;
        timeout(
            REQUEST_TIMEOUT,
            self.client.request(reply, Bytes::from_static(b"+ACK")),
        )
        .await??;
        match timeout(REQUEST_TIMEOUT, self.stream.delete_message(sequence)).await? {
            Ok(_) => {}
            Err(error) => match error.kind() {
                stream::DeleteMessageErrorKind::JetStream(api)
                    if api.error_code() == ErrorCode::NO_MESSAGE_FOUND => {}
                _ => tracing::warn!(error = %error, "Secondary archive backlog cleanup failed"),
            },
        }
        Ok(())
    }

    async fn process(&self, message: Held) {
        let Some(position) = message.delivery.position.clone() else {
            tracing::error!("Invalid secondary archive delivery metadata");
            return;
        };
        let sequence = position.sequence;
        let result = match self.copy(&message).await {
            Ok(result) => {
                if let Err(error) = self.acknowledge(&message, sequence).await {
                    tracing::warn!(
                        sequence,
                        error = format!("{error:#}"),
                        "Secondary archive ack failed"
                    );
                    return;
                }
                result
            }
            Err(error) => {
                let (result, terminal) = failure(&error);
                let error = format!("{error:#}");
                let verdict = if terminal {
                    tracing::error!(sequence, error, "Secondary archive permanently failed");
                    Verdict::Terminate("permanent_archive_secondary_error")
                } else {
                    tracing::warn!(sequence, result, error, "Secondary archive will retry");
                    Verdict::Retry(nak_delay(position.delivered))
                };
                if let Err(error) = self.client.reply(&message.delivery, verdict).await {
                    tracing::warn!(sequence, error = %error, "Secondary archive settle failed");
                }
                result
            }
        };
        self.instruments.uploads.with_label_values(&[result]).inc();
    }

    async fn upload(&self, object: &ReplicaObject) -> Result<&'static str> {
        let cached = self.cache.lock().expect("secondary cache").get(object);
        let staged;
        let source = match cached {
            Some(data) => {
                self.instruments.cache_hits.inc();
                Source::Bytes(data)
            }
            None => {
                staged = self.download(object).await?;
                Source::File(staged.path().to_owned())
            }
        };
        let relative = object.key.strip_prefix(&self.prefix).unwrap_or(&object.key);
        let key = format!("{}{relative}", self.settings.prefix);
        let progress = Progress::new();
        let body = jammy_s3::body(&source, object.size as u64, progress.clone()).await?;
        let call = self
            .target
            .put_object()
            .bucket(&self.settings.bucket)
            .key(&key)
            .body(body)
            .content_length(object.size)
            .content_type(PARQUET)
            .storage_class(StorageClass::from(self.settings.storage_class.as_str()))
            .if_none_match("*")
            .metadata("sha256", &object.sha256)
            .customize()
            .disable_payload_signing()
            .send();
        let put = tokio::select! {
            result = call => result.map_err(S3Error::from),
            () = progress.stalled() => Err(S3Error::timeout("PutObject")),
        };
        match put {
            Ok(_) => return Ok("ok"),
            Err(error) if error.status == Some(412) => {}
            Err(error) => return Err(error.into()),
        }
        let head = self
            .target
            .head_object()
            .bucket(&self.settings.bucket)
            .key(&key)
            .send();
        let existing = bounded("HeadObject", head).await?;
        let stored = existing
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("sha256"));
        if existing.content_length != Some(object.size) || stored != Some(&object.sha256) {
            return Err(ReplicaContent(
                "secondary object already exists with different content".to_owned(),
            )
            .into());
        }
        Ok("skipped")
    }

    async fn download(&self, object: &ReplicaObject) -> Result<NamedTempFile> {
        let mut body = self
            .primary
            .get(&object.key)
            .await?
            .take(object.size as u64 + 1);
        let staged = tempfile::Builder::new()
            .prefix("jammy-replica-")
            .suffix(".parquet")
            .tempfile_in(&self.stage)?;
        let mut output = tokio::fs::File::from_std(staged.reopen()?);
        let mut hash = Sha256::new();
        let mut buffer = vec![0; 128 << 10];
        let mut size = 0;
        loop {
            match body.read(&mut buffer).await? {
                0 => break,
                read => {
                    size += read as i64;
                    hash.update(&buffer[..read]);
                    output.write_all(&buffer[..read]).await?;
                }
            }
        }
        output.flush().await?;
        if size != object.size || hex::encode(hash.finalize()) != object.sha256 {
            return Err(ReplicaContent(format!(
                "primary object changed since enqueue (etag {:?})",
                object.primary_etag
            ))
            .into());
        }
        Ok(staged)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(key: &str, size: i64) -> ReplicaObject {
        ReplicaObject {
            key: key.to_owned(),
            size,
            ..ReplicaObject::default()
        }
    }

    #[test]
    fn cache_evicts_least_recent() {
        let mut cache = Cache::new(10);
        for key in ["a", "b"] {
            cache.put(&object(key, 5), Bytes::from_static(b"12345"));
        }
        assert!(cache.get(&object("a", 5)).is_some());
        cache.put(&object("c", 5), Bytes::from_static(b"12345"));
        assert!(cache.get(&object("b", 5)).is_none());
        assert!(cache.get(&object("a", 5)).is_some());
        cache.put(&object("big", 11), Bytes::new());
        assert_eq!(cache.entries.len(), 2);
    }

    #[test]
    fn classifies_copy_failures() {
        let s3 = |status: Option<u16>, code: Option<&str>| -> anyhow::Error {
            S3Error {
                status,
                code: code.map(str::to_owned),
                io: false,
                detail: String::new(),
            }
            .into()
        };
        for (error, want) in [
            (ReplicaContent("x".into()).into(), ("failed", true)),
            (s3(Some(400), Some("BadDigest")), ("failed", true)),
            (s3(Some(403), Some("AccessDenied")), ("failed", false)),
            (s3(Some(429), None), ("retry", false)),
            (s3(Some(503), None), ("retry", false)),
            (s3(None, None), ("retry", false)),
        ] {
            assert_eq!(failure(&error), want, "{error:?}");
        }
    }
}

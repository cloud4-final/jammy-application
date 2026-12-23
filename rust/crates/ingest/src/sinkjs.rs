use std::collections::BTreeMap;
use std::error::Error;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{anyhow, bail};
use async_nats::client::{RequestError, RequestErrorKind};
use async_nats::jetstream::consumer::AckPolicy;
use async_nats::jetstream::context::{ConsumerInfoErrorKind, GetStreamErrorKind, PublishErrorKind};
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::publish::PublishAck;
use async_nats::jetstream::stream::{
    Config as StreamConfig, DiscardPolicy, RetentionPolicy, StorageType, Stream,
};
use async_nats::jetstream::{self, ErrorCode};
use async_nats::{Client, HeaderMap};
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use jammy_common::gate::REJECT_REASONS;
use jammy_common::obs::{self, Metrics};
use jammy_common::{natsx, pb};
use prometheus::{IntCounter, IntCounterVec};
use prost::Message;
use tokio::time::{Instant, timeout, timeout_at};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::server::{Backend, Batch, StoreError};

const PROTOBUF: &str = "application/x-protobuf";
const QUARANTINE_BUDGET: Duration = Duration::from_secs(5);
const PUBLISH_ATTEMPT: Duration = Duration::from_secs(1);
const PUBLISH_RETRY_WAIT: Duration = Duration::from_millis(250);
const CHECK_BUDGET: Duration = Duration::from_secs(2);
const QUARANTINE_INFLIGHT: usize = 1024;
const DURABLES: [&str; 2] = ["archiver", "processor"];

#[derive(Clone, Debug)]
pub struct Options {
    pub stream: String,
    pub max_age: Duration,
    pub max_bytes: i64,
    pub replicas: usize,
    pub retention: RetentionPolicy,
    pub discard: DiscardPolicy,
    pub quarantine_age: Duration,
    pub quarantine_bytes: i64,
    pub quarantine_replicas: usize,
    pub publish_retry_total: Duration,
}

pub struct Sink {
    client: Client,
    js: jetstream::Context,
    raw: StreamConfig,
    rejected: StreamConfig,
    retry_total: Duration,
    last_ready: AtomicBool,
    failures: IntCounterVec,
    retries: IntCounterVec,
    unconfirmed: IntCounter,
    check_errors: IntCounterVec,
}

enum CheckError {
    Definitive(String),
    Transient {
        reason: &'static str,
        message: String,
    },
}

impl CheckError {
    fn message(&self) -> &str {
        match self {
            Self::Definitive(message) | Self::Transient { message, .. } => message,
        }
    }

    fn transient(error: &(dyn Error + 'static)) -> Self {
        let mut reason = "error";
        let mut source = Some(error);
        while let Some(current) = source {
            if let Some(request) = current.downcast_ref::<RequestError>() {
                reason = match request.kind() {
                    RequestErrorKind::TimedOut => "timeout",
                    RequestErrorKind::NoResponders => "no_responders",
                    _ => reason,
                };
            }
            if let Some(api) = current.downcast_ref::<jetstream::Error>()
                && matches!(api.code(), 401 | 403)
            {
                reason = "auth";
            }
            source = current.source();
        }
        Self::Transient {
            reason,
            message: error.to_string(),
        }
    }
}

fn stream_config(
    name: String,
    subject: String,
    max_age: Duration,
    max_bytes: i64,
    replicas: usize,
) -> StreamConfig {
    StreamConfig {
        name,
        subjects: vec![subject],
        max_age,
        max_bytes,
        retention: RetentionPolicy::Limits,
        discard: DiscardPolicy::New,
        storage: StorageType::File,
        num_replicas: replicas,
        duplicate_window: Duration::from_secs(120),
        ..Default::default()
    }
}

fn describe_drift(actual: &StreamConfig, desired: &StreamConfig) -> Option<[String; 3]> {
    let pairs = [
        (
            "replicas",
            actual.num_replicas.to_string(),
            desired.num_replicas.to_string(),
        ),
        (
            "max_bytes",
            actual.max_bytes.to_string(),
            desired.max_bytes.to_string(),
        ),
        (
            "max_age",
            format!("{:?}", actual.max_age),
            format!("{:?}", desired.max_age),
        ),
        (
            "discard",
            format!("{:?}", actual.discard),
            format!("{:?}", desired.discard),
        ),
        (
            "retention",
            format!("{:?}", actual.retention),
            format!("{:?}", desired.retention),
        ),
    ];
    let changed: Vec<_> = pairs
        .into_iter()
        .filter(|(_, have, want)| have != want)
        .collect();
    (!changed.is_empty()).then(|| {
        [
            changed.iter().map(|c| c.0).collect::<Vec<_>>().join(","),
            changed
                .iter()
                .map(|c| c.1.as_str())
                .collect::<Vec<_>>()
                .join(","),
            changed
                .iter()
                .map(|c| c.2.as_str())
                .collect::<Vec<_>>()
                .join(","),
        ]
    })
}

impl Sink {
    pub fn new(client: Client, options: &Options, metrics: &Metrics) -> anyhow::Result<Self> {
        let name = &options.stream;
        let mut raw = stream_config(
            name.clone(),
            format!("jammy.raw.{name}"),
            options.max_age,
            options.max_bytes,
            options.replicas,
        );
        raw.retention = options.retention;
        raw.discard = options.discard;
        let rejected = stream_config(
            format!("quarantine-{name}"),
            format!("jammy.quarantine.{name}"),
            options.quarantine_age,
            options.quarantine_bytes,
            options.quarantine_replicas,
        );
        let failures = metrics.counter(
            "jammy_ingest_quarantine_failures_total",
            "Rejected events whose quarantine publish failed.",
            &["reason"],
        )?;
        for reason in REJECT_REASONS {
            failures.with_label_values(&[reason]);
        }
        let retries = metrics.counter(
            "jammy_ingest_publish_retries_total",
            "Retried raw publishes.",
            &["reason"],
        )?;
        for reason in ["no_responders", "timeout"] {
            retries.with_label_values(&[reason]);
        }
        let js = jetstream::ContextBuilder::new()
            .timeout(Duration::from_secs(5))
            .ack_timeout(Duration::from_secs(10))
            .max_ack_inflight(4096)
            .backpressure_on_inflight(true)
            .build(client.clone());
        Ok(Self {
            client,
            js,
            raw,
            rejected,
            retry_total: options.publish_retry_total,
            last_ready: AtomicBool::new(false),
            failures,
            retries,
            unconfirmed: metrics
                .counter(
                    "jammy_ingest_publish_unconfirmed_total",
                    "Failed raw publishes that may be stored.",
                    &[],
                )?
                .with_label_values::<&str>(&[]),
            check_errors: metrics.counter(
                "jammy_ingest_interest_check_errors_total",
                "Readiness lookup errors that kept the last state.",
                &["reason"],
            )?,
        })
    }

    async fn stream(&self, name: &str) -> Result<Stream, CheckError> {
        self.js
            .get_stream(name)
            .await
            .map_err(|error| match error.kind() {
                GetStreamErrorKind::JetStream(api)
                    if api.error_code() == ErrorCode::STREAM_NOT_FOUND =>
                {
                    CheckError::Definitive(error.to_string())
                }
                _ => CheckError::transient(&error),
            })
    }

    async fn check_durable(&self, stream: &Stream, name: &str) -> Result<(), CheckError> {
        let subject = &self.raw.subjects[0];
        let info = stream
            .consumer_info(name)
            .await
            .map_err(|error| match error.kind() {
                ConsumerInfoErrorKind::NotFound | ConsumerInfoErrorKind::StreamNotFound => {
                    CheckError::Definitive(format!(
                        "interest stream requires {name} durable: {error}"
                    ))
                }
                _ => CheckError::transient(&error),
            })?;
        let config = info.config;
        let captures = &config.filter_subject == subject
            || config.filter_subjects.contains(subject)
            || (config.filter_subject.is_empty() && config.filter_subjects.is_empty());
        if config.durable_name.as_deref() != Some(name)
            || config.ack_policy != AckPolicy::Explicit
            || config.deliver_subject.is_some()
            || !captures
        {
            return Err(CheckError::Definitive(format!(
                "interest stream requires {name} durable pull consumer with explicit ACK \
                 and either no filter or an exact filter for {subject}"
            )));
        }
        Ok(())
    }

    async fn ensure(&self, desired: &StreamConfig) -> Result<(), CheckError> {
        let stream = match self.stream(&desired.name).await {
            Err(CheckError::Definitive(_)) if desired.retention == RetentionPolicy::Interest => {
                return Err(CheckError::Definitive(
                    "owner must provision the Interest stream and its archiver and processor durables \
                     before ingest can publish"
                        .into(),
                ));
            }
            Err(CheckError::Definitive(_)) => match self.js.create_stream(desired.clone()).await {
                Ok(_) => return Ok(()),
                Err(create) => match self.stream(&desired.name).await {
                    Ok(stream) => stream,
                    Err(_) => return Err(CheckError::transient(&create)),
                },
            },
            other => other?,
        };
        let actual = &stream.cached_info().config;
        if let Some(subject) = desired
            .subjects
            .iter()
            .find(|s| !actual.subjects.contains(s))
        {
            return Err(CheckError::Transient {
                reason: "error",
                message: format!("existing stream does not capture subject {subject}"),
            });
        }
        if let Some([field, actual, wanted]) = describe_drift(actual, desired) {
            tracing::warn!(
                stream = desired.name,
                field,
                actual,
                desired = wanted,
                "Stream config differs from desired; not modified"
            );
        }
        if desired.name == self.raw.name && actual.retention == RetentionPolicy::Interest {
            for name in DURABLES {
                self.check_durable(&stream, name).await?;
            }
        }
        Ok(())
    }

    async fn check_raw(&self) -> Result<(), CheckError> {
        let stream = self.stream(&self.raw.name).await?;
        if stream.cached_info().config.retention != RetentionPolicy::Interest {
            return Ok(());
        }
        let mut transient = Ok(());
        for name in DURABLES {
            match self.check_durable(&stream, name).await {
                Err(error @ CheckError::Definitive(_)) => return Err(error),
                Err(error) if transient.is_ok() => transient = Err(error),
                _ => {}
            }
        }
        transient
    }

    async fn publish_raw(
        &self,
        message: PublishMessage,
        batch_id: &str,
    ) -> Result<bool, StoreError> {
        let deadline = Instant::now() + self.retry_total;
        let mut maybe_stored = false;
        loop {
            let attempt = async {
                self.js
                    .send_publish(self.raw.subjects[0].clone(), message.clone())
                    .await?
                    .await
            };
            let limit = deadline.min(Instant::now() + PUBLISH_ATTEMPT);
            let (error, reason) = match timeout_at(limit, attempt).await {
                Ok(Ok(PublishAck { duplicate, .. })) => return Ok(duplicate && !maybe_stored),
                Ok(Err(error)) => match error.kind() {
                    PublishErrorKind::MaxPayloadExceeded => return Err(StoreError::MaxPayload),
                    PublishErrorKind::StreamNotFound => (error.to_string(), Some("no_responders")),
                    PublishErrorKind::TimedOut => {
                        maybe_stored = true;
                        (error.to_string(), Some("timeout"))
                    }
                    _ => {
                        let source = error.source().map(ToString::to_string).unwrap_or_default();
                        (format!("{error}: {source}"), None)
                    }
                },
                Err(_) => {
                    maybe_stored = true;
                    ("publish attempt timed out".to_owned(), Some("timeout"))
                }
            };
            if let Some(reason) = reason
                && Instant::now() < deadline
            {
                self.retries.with_label_values(&[reason]).inc();
                tracing::warn!(
                    batch_id,
                    stream = self.raw.name,
                    reason,
                    error,
                    "Publish retry"
                );
                tokio::time::sleep_until(deadline.min(Instant::now() + PUBLISH_RETRY_WAIT)).await;
                if Instant::now() < deadline {
                    continue;
                }
            }
            if maybe_stored {
                self.unconfirmed.inc();
                tracing::warn!(
                    batch_id,
                    stream = self.raw.name,
                    stored = true,
                    error,
                    "Publish not confirmed; batch may be stored"
                );
            }
            return Err(StoreError::Failed(error));
        }
    }

    async fn quarantine(&self, batch: &Batch, base: &HeaderMap) -> Result<bool, StoreError> {
        let rejected = &batch.verdict.rejected;
        if rejected.is_empty() {
            return Ok(true);
        }
        let batch_id = batch.envelope.batch_id.as_str();
        let deadline = Instant::now() + QUARANTINE_BUDGET;
        let subject = &self.rejected.subjects[0];
        let publishes: Vec<_> = rejected
            .iter()
            .map(|(index, reason)| async move {
                let mut headers = base.clone();
                headers.insert("Nats-Msg-Id", format!("{batch_id}:q:{index}"));
                headers.insert("Jammy-Batch-Id", batch_id);
                headers.insert("Jammy-Reason", *reason);
                let message = PublishMessage::build()
                    .payload(batch.envelope.events[*index].encode_to_vec().into())
                    .headers(headers)
                    .expected_stream(&self.rejected.name);
                let publish = async { self.js.send_publish(subject.clone(), message).await?.await };
                (*reason, timeout_at(deadline, publish).await)
            })
            .collect();
        let mut results = futures::stream::iter(publishes).buffer_unordered(QUARANTINE_INFLIGHT);
        let mut all_duplicate = true;
        let mut failed = BTreeMap::new();
        let mut first = None;
        while let Some((reason, result)) = results.next().await {
            let error = match result {
                Ok(Ok(ack)) => {
                    all_duplicate &= ack.duplicate;
                    continue;
                }
                Ok(Err(error)) if error.kind() == PublishErrorKind::MaxPayloadExceeded => {
                    StoreError::MaxPayload
                }
                Ok(Err(error)) => StoreError::Failed(error.to_string()),
                Err(_) => StoreError::Failed("quarantine publish timed out".into()),
            };
            *failed.entry(reason).or_insert(0u64) += 1;
            first.get_or_insert(error);
        }
        let Some(error) = first else {
            return Ok(all_duplicate);
        };
        for (reason, count) in &failed {
            self.failures.with_label_values(&[*reason]).inc_by(*count);
        }
        let total: u64 = failed.values().sum();
        tracing::warn!(batch_id, failed = total, error = %error, "Quarantine publish failed");
        Err(error)
    }
}

fn compress(raw: &[u8]) -> Result<Bytes, StoreError> {
    thread_local! {
        static ENCODER: std::cell::RefCell<Option<zstd::bulk::Compressor<'static>>> =
            const { std::cell::RefCell::new(None) };
    }
    ENCODER
        .with_borrow_mut(|slot| {
            let encoder = match slot {
                Some(encoder) => encoder,
                None => slot.insert(zstd::bulk::Compressor::new(1)?),
            };
            encoder.compress(raw)
        })
        .map(Bytes::from)
        .map_err(|error| StoreError::Failed(error.to_string()))
}

#[async_trait]
impl Backend for Sink {
    async fn prepare(&self) -> anyhow::Result<()> {
        if !natsx::connected(&self.client) {
            bail!("NATS unavailable");
        }
        if let Err(error) = self.ensure(&self.raw).await {
            if matches!(error, CheckError::Definitive(_)) {
                self.last_ready.store(false, Ordering::Release);
            }
            return Err(anyhow!("stream {}: {}", self.raw.name, error.message()));
        }
        self.last_ready.store(true, Ordering::Release);
        if let Err(error) = self.ensure(&self.rejected).await {
            tracing::warn!(
                stream = self.rejected.name,
                error = error.message(),
                "Quarantine stream prepare failed"
            );
        }
        Ok(())
    }

    async fn check(&self) -> bool {
        if !natsx::connected(&self.client) {
            return false;
        }
        let result = timeout(CHECK_BUDGET, self.check_raw())
            .await
            .unwrap_or_else(|_| {
                Err(CheckError::Transient {
                    reason: "timeout",
                    message: "readiness lookup timed out".into(),
                })
            });
        match result {
            Ok(()) => self.last_ready.store(true, Ordering::Release),
            Err(CheckError::Definitive(_)) => self.last_ready.store(false, Ordering::Release),
            Err(CheckError::Transient { reason, message }) => {
                let reason = if natsx::connected(&self.client) {
                    reason
                } else {
                    "disconnected"
                };
                self.check_errors.with_label_values(&[reason]).inc();
                tracing::warn!(
                    stream = self.raw.name,
                    reason,
                    error = message,
                    "Readiness check error; keeping last good state"
                );
            }
        }
        self.last_ready.load(Ordering::Acquire)
    }

    async fn store(&self, batch: &Batch) -> Result<bool, StoreError> {
        let envelope = &batch.envelope;
        let mut base = HeaderMap::new();
        base.insert("Jammy-Ingest-Id", batch.ingest_id.as_str());
        base.insert(
            "Jammy-Received-At-Ms",
            batch.received_at.timestamp_millis().to_string(),
        );
        obs::inject_nats(&tracing::Span::current().context(), &mut base);
        if batch.verdict.accepted.is_empty() {
            return self.quarantine(batch, &base).await;
        }
        let (body, encoding) = if batch.protobuf && batch.verdict.rejected.is_empty() {
            (batch.wire.clone(), batch.encoding.as_str())
        } else {
            let accepted = pb::EventBatch {
                batch_id: envelope.batch_id.clone(),
                producer_id: envelope.producer_id.clone(),
                events: batch
                    .verdict
                    .accepted
                    .iter()
                    .map(|i| envelope.events[*i].clone())
                    .collect(),
            };
            (compress(&accepted.encode_to_vec())?, "zstd")
        };
        let mut headers = base.clone();
        headers.insert("Nats-Msg-Id", envelope.batch_id.as_str());
        headers.insert("Content-Type", PROTOBUF);
        if !encoding.is_empty() {
            headers.insert("Content-Encoding", encoding);
        }
        let message = PublishMessage::build()
            .payload(body)
            .headers(headers)
            .expected_stream(&self.raw.name);
        let duplicate = self.publish_raw(message, &envelope.batch_id).await?;
        let _ = self.quarantine(batch, &base).await;
        Ok(duplicate)
    }
}

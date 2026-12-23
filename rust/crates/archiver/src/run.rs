use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use anyhow::{Result, bail};
use async_nats::Client;
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::{self};
use async_trait::async_trait;
use chrono::TimeDelta;
use deadpool_postgres::Pool;
use jammy_common::admin::Admin;
use jammy_common::obs::{Metrics, Telemetry, extract_nats};
use jammy_common::{dbx, natsx};
use jammy_s3::Bucket;
use opentelemetry::trace::TraceContextExt;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span, field};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::archive::Archive;
use crate::classify::retry_reason;
use crate::exportdb::{Exporter, is_lock_timeout};
use crate::instruments::Instruments;
use crate::pull::{Flusher, Held, Limits, RETRY_WAIT, Subscription, Worker, pause};
use crate::secondary::{self, Plan};
use crate::settings::Settings;
use crate::sourcejs::Archiver;

const CHECK_TIMEOUT: Duration = Duration::from_secs(1);

pub fn prepare_stage(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !entry.file_type()?.is_file()
            || !name.starts_with("jammy-")
            || !name.ends_with(".parquet")
        {
            continue;
        }
        match std::fs::remove_file(entry.path()) {
            Err(error) if error.kind() != ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    Ok(())
}

struct StreamStatus {
    name: String,
    ready: AtomicBool,
}

struct Readiness {
    bucket: Bucket,
    prefix: String,
    pool: Option<Pool>,
    client: Option<Client>,
    streams: Vec<StreamStatus>,
}

impl Readiness {
    async fn streams_ready(&self, client: &Client) -> bool {
        if !natsx::connected(client) || client.flush().await.is_err() {
            return false;
        }
        let js = jetstream::new(client.clone());
        for stream in &self.streams {
            if !stream.ready.load(SeqCst) || js.get_stream(&stream.name).await.is_err() {
                return false;
            }
        }
        true
    }

    async fn check(&self) -> bool {
        let source = async {
            match (&self.pool, &self.client) {
                (Some(pool), _) => dbx::ping(pool, CHECK_TIMEOUT).await,
                (None, Some(client)) => self.streams_ready(client).await,
                (None, None) => false,
            }
        };
        let storage = async {
            self.bucket
                .client
                .list_objects_v2()
                .bucket(&self.bucket.name)
                .max_keys(1)
                .set_prefix((!self.prefix.is_empty()).then(|| self.prefix.clone()))
                .send()
                .await
                .is_ok()
        };
        timeout(CHECK_TIMEOUT, async { source.await && storage.await })
            .await
            .unwrap_or(false)
    }
}

struct Traced(Archiver);

fn flush_span(messages: &[Held]) -> Span {
    let span = tracing::info_span!(
        "flush",
        otel.name = "archive.flush",
        otel.kind = "consumer",
        otel.status_code = field::Empty,
        messaging.batch.message_count = messages.len(),
    );
    let mut linked = Vec::new();
    for message in messages {
        let context = extract_nats(&message.delivery.headers);
        let parent = context.span().span_context().clone();
        if !parent.is_valid() {
            continue;
        }
        if linked.is_empty() {
            let _ = span.set_parent(context.clone());
        }
        let id = (parent.trace_id(), parent.span_id());
        if !linked.contains(&id) {
            linked.push(id);
            span.add_link(parent);
        }
    }
    span
}

#[async_trait]
impl Flusher for Traced {
    async fn flush(&self, messages: &[Held]) -> Result<()> {
        let span = flush_span(messages);
        let result = self.0.flush(messages).instrument(span.clone()).await;
        if let Err(error) = &result {
            span.record("otel.status_code", "ERROR");
            span.in_scope(|| {
                tracing::warn!(
                    reason = retry_reason(error),
                    error = format!("{error:#}"),
                    "JetStream archive flush failed"
                );
            });
        }
        result
    }
}

struct Streams {
    settings: Settings,
    client: Client,
    archiver: Traced,
    instruments: Instruments,
    readiness: Arc<Readiness>,
    stop: CancellationToken,
}

pub fn consumer_config(durable: &str, ack_wait: Duration, stream: &str) -> pull::Config {
    pull::Config {
        durable_name: Some(durable.to_owned()),
        ack_policy: AckPolicy::Explicit,
        ack_wait,
        max_deliver: -1,
        filter_subject: format!("jammy.raw.{stream}"),
        ..pull::Config::default()
    }
}

impl Streams {
    async fn consume(&self, status: &StreamStatus) -> Result<()> {
        let stream = &status.name;
        let config = consumer_config(&self.settings.consumer, self.settings.ack_wait, stream);
        let js = jetstream::new(self.client.clone());
        let consumer: PullConsumer = js.create_consumer_on_stream(config, stream).await?;
        status.ready.store(true, SeqCst);
        tracing::info!(
            stream,
            consumer = self.settings.consumer,
            "JetStream consumer ready"
        );
        let worker = Worker {
            flusher: &self.archiver,
            replies: &self.client,
            limits: Limits {
                flush_bytes: self.settings.flush_bytes,
                interval: self.settings.flush_interval,
                ack_wait: self.settings.ack_wait,
                drain: self.settings.drain_budget(),
            },
            instruments: &self.instruments,
            stop: &self.stop,
        };
        worker.run(&mut Subscription::new(consumer)).await
    }

    async fn supervise(self: Arc<Self>, index: usize) {
        let readiness = self.readiness.clone();
        let status = &readiness.streams[index];
        while !self.stop.is_cancelled() {
            if natsx::connected(&self.client)
                && let Err(error) = self.consume(status).await
                && !self.stop.is_cancelled()
            {
                tracing::warn!(
                    stream = status.name,
                    error = format!("{error:#}"),
                    "JetStream archive consumer unavailable"
                );
            }
            status.ready.store(false, SeqCst);
            pause(&self.stop, RETRY_WAIT).await;
        }
    }
}

async fn export(
    mut exporter: Exporter,
    idle: Duration,
    instruments: Instruments,
    stop: CancellationToken,
) {
    while !stop.is_cancelled() {
        let span = tracing::info_span!(
            "export",
            otel.name = "archive.export",
            otel.status_code = field::Empty
        );
        let error = match exporter.export_next().instrument(span.clone()).await {
            Ok(true) => continue,
            Ok(false) => {
                pause(&stop, idle).await;
                continue;
            }
            Err(error) => error,
        };
        let reason = retry_reason(&error);
        let detail = format!("{error:#}");
        instruments.retry(reason);
        span.record("otel.status_code", "ERROR");
        tracing::warn!(reason, error = detail, "Direct DB archive export failed");
        let mut wait = RETRY_WAIT;
        if is_lock_timeout(&error) {
            instruments.lock_timeouts.inc();
            wait = wait.max(exporter.lock_backoff());
            if exporter.lock_alert() {
                tracing::error!(
                    backoff = ?exporter.lock_backoff(),
                    error = detail,
                    "Direct DB archive export hit 55P03 lock_timeout repeatedly"
                );
            }
        }
        pause(&stop, wait).await;
    }
}

async fn attach_secondary(
    plan: &Plan,
    client: &Client,
    stop: &CancellationToken,
) -> Option<Arc<secondary::Uploader>> {
    while !stop.is_cancelled() {
        match plan.start(client).await {
            Ok(uploader) => return Some(uploader),
            Err(error) => tracing::warn!(
                error = format!("{error:#}"),
                "Secondary archive setup failed"
            ),
        }
        pause(stop, RETRY_WAIT).await;
    }
    None
}

async fn serve(settings: Settings, metrics: &Metrics, stop: CancellationToken) -> Result<()> {
    prepare_stage(&settings.stage)?;
    let instruments = Instruments::new(metrics, &settings.streams)?;
    let bucket = Bucket::new(
        settings.primary_client().await?,
        &settings.bucket,
        settings.upload_bps,
    );
    let plan = match &settings.secondary {
        Some(secondary) => Some(Plan::new(
            secondary.clone(),
            secondary::target(secondary).await?,
            bucket.clone(),
            &settings.prefix,
            &settings.stage,
            metrics,
        )?),
        None => None,
    };
    let pool = match settings.database.clone() {
        Some(database) => Some(database.open()?),
        None => None,
    };
    let client = if pool.is_none() || plan.is_some() {
        metrics.nats_events()?;
        Some(natsx::connect().await?)
    } else {
        None
    };
    let readiness = Arc::new(Readiness {
        bucket: bucket.clone(),
        prefix: settings.prefix.clone(),
        pool: pool.clone(),
        client: client.clone(),
        streams: settings
            .streams
            .iter()
            .map(|name| StreamStatus {
                name: name.clone(),
                ready: AtomicBool::new(false),
            })
            .collect(),
    });
    let checked = readiness.clone();
    let admin = Admin::new(metrics.clone()).check("dependencies", move || {
        let readiness = checked.clone();
        async move { readiness.check().await }
    });
    let server = admin.start(settings.common.admin_port).await?;
    let budget = settings
        .common
        .shutdown_timeout
        .saturating_sub(Duration::from_secs(1));
    let lateness = TimeDelta::from_std(settings.lateness)?;
    let mut archive = Archive::new(
        Arc::new(bucket),
        settings.stage.clone(),
        settings.zstd_level,
        instruments.clone(),
    );
    let mut workers = JoinSet::new();
    if let (Some(plan), Some(client)) = (&plan, &client) {
        archive.secondary = attach_secondary(plan, client, &stop).await;
        if let Some(uploader) = &archive.secondary {
            workers.spawn(uploader.clone().run(stop.clone()));
        }
    }
    if let Some(pool) = pool {
        let exporter = Exporter::new(pool, archive, lateness, &settings.prefix);
        let idle = settings.flush_interval;
        workers.spawn(export(exporter, idle, instruments, stop.clone()));
    } else if let Some(client) = &client {
        let replies = Arc::new(client.clone());
        let archiver = Archiver::new(archive, replies, lateness, &settings.prefix);
        let count = settings.streams.len();
        let streams = Arc::new(Streams {
            settings,
            client: client.clone(),
            archiver: Traced(archiver),
            instruments,
            readiness,
            stop: stop.clone(),
        });
        for index in 0..count {
            workers.spawn(streams.clone().supervise(index));
        }
    }
    tokio::select! {
        () = stop.cancelled() => {}
        Some(ended) = workers.join_next() => {
            if !stop.is_cancelled() {
                ended?;
                bail!("archiver worker ended unexpectedly");
            }
        }
    }
    let deadline = Instant::now() + budget;
    admin.set_draining();
    tracing::info!("Archiver shutting down, draining pending batches");
    while workers.join_next().await.is_some() {}
    if let Some(client) = &client {
        let _ = timeout_at(deadline, client.flush()).await;
    }
    server
        .shutdown(deadline.saturating_duration_since(Instant::now()))
        .await;
    tracing::info!("Archiver stopped");
    Ok(())
}

pub async fn run(settings: Settings, stop: CancellationToken) -> Result<()> {
    let telemetry = Telemetry::setup("archiver", &settings.common)?;
    settings.log();
    let result = serve(settings, &telemetry.metrics, stop).await;
    telemetry.shutdown(Duration::from_secs(1)).await;
    result
}

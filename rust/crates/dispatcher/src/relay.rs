use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_nats::jetstream::context::GetStreamErrorKind;
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::stream::{Compression, Config, DiscardPolicy, StorageType};
use async_nats::jetstream::{self, ErrorCode};
use deadpool_postgres::Pool;
use jammy_common::obs::Metrics;
use prometheus::{IntCounterVec, IntGauge};
use serde::Serialize;
use serde_json::value::RawValue;
use tokio::time::{Instant, sleep, timeout};

const BATCH: i64 = 100;
const PURGE_INTERVAL: Duration = Duration::from_secs(600);
const INTERVAL: Duration = Duration::from_secs(1);
const PREPARE_TIMEOUT: Duration = Duration::from_secs(5);
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(2);
const DUPLICATE_WINDOW: Duration = Duration::from_secs(120);

#[derive(Clone, Debug, PartialEq)]
pub struct Settings {
    pub stream: String,
    pub max_age: Duration,
    pub max_bytes: i64,
    pub replicas: usize,
}

type Active = Box<dyn Fn() -> bool + Send + Sync>;

pub struct Relay {
    pool: Pool,
    jetstream: jetstream::Context,
    settings: Settings,
    active: Active,
    events: IntCounterVec,
    backlog: IntGauge,
    purge_at: Instant,
}

#[derive(Serialize)]
struct Envelope {
    schema_version: u8,
    event_id: String,
    seq: i64,
    event_type: String,
    site_id: String,
    occurred_at: String,
    instruction_id: Option<String>,
    generation: Option<i64>,
    epoch: Option<i64>,
    data: Box<RawValue>,
}

impl Relay {
    pub fn new(
        pool: Pool,
        jetstream: jetstream::Context,
        settings: Settings,
        active: Active,
        metrics: &Metrics,
    ) -> Result<Self> {
        Ok(Self {
            pool,
            jetstream,
            settings,
            active,
            events: metrics.counter(
                "jammy_dispatcher_control_events_total",
                "Control events relayed by result.",
                &["result"],
            )?,
            backlog: metrics.gauge(
                "jammy_dispatcher_control_events_backlog",
                "Control events not yet published.",
            )?,
            purge_at: Instant::now(),
        })
    }

    pub async fn ensure_stream(&self) -> Result<()> {
        let settings = &self.settings;
        let desired = Config {
            name: settings.stream.clone(),
            subjects: vec![format!("jammy.control.{}.>", settings.stream)],
            max_age: settings.max_age,
            max_bytes: settings.max_bytes,
            discard: DiscardPolicy::New,
            storage: StorageType::File,
            compression: Some(Compression::None),
            num_replicas: settings.replicas,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        };
        let actual = match self.jetstream.get_stream(&settings.stream).await {
            Ok(stream) => stream.cached_info().config.clone(),
            Err(error) => {
                let missing = matches!(error.kind(), GetStreamErrorKind::JetStream(api)
                    if api.error_code() == ErrorCode::STREAM_NOT_FOUND);
                if !missing {
                    return Err(error.into());
                }
                return match self.jetstream.create_stream(desired).await {
                    Err(error) if !name_in_use(&error) => Err(error.into()),
                    _ => Ok(()),
                };
            }
        };
        let subject = &desired.subjects[0];
        if !actual.subjects.contains(subject) {
            let name = &settings.stream;
            bail!("existing stream {name} does not capture subject {subject}");
        }
        let compared = |config: &Config| {
            [
                ("replicas", config.num_replicas.to_string()),
                ("max_bytes", config.max_bytes.to_string()),
                ("max_age", format!("{:?}", config.max_age)),
                ("discard", format!("{:?}", config.discard)),
            ]
        };
        for ((field, actual), (_, desired)) in compared(&actual).iter().zip(compared(&desired)) {
            if *actual != desired {
                tracing::warn!(
                    stream = settings.stream,
                    field,
                    actual,
                    desired,
                    "Control events stream config differs from desired; not modified"
                );
            }
        }
        Ok(())
    }

    async fn refresh_backlog(&self) -> Result<()> {
        let sql = "SELECT count(*) FROM jammy.control_events WHERE published_at IS NULL";
        let client = self.pool.get().await?;
        let statement = client.prepare_cached(sql).await?;
        let row = client.query_one(&statement, &[]).await?;
        self.backlog.set(row.get(0));
        Ok(())
    }

    async fn purge(&self) -> Result<()> {
        let sql = "DELETE FROM jammy.control_events WHERE published_at < now() - interval '7 days'";
        self.pool.get().await?.execute(sql, &[]).await?;
        Ok(())
    }

    async fn unpublished(&self) -> Result<Vec<Envelope>> {
        let client = self.pool.get().await?;
        let statement = client
            .prepare_cached(include_str!("sql/unpublished.sql"))
            .await?;
        let rows = client.query(&statement, &[&BATCH]).await?;
        rows.iter()
            .map(|row| {
                Ok(Envelope {
                    schema_version: 1,
                    event_id: row.try_get(0)?,
                    seq: row.try_get(1)?,
                    event_type: row.try_get(2)?,
                    site_id: row.try_get(3)?,
                    occurred_at: row.try_get(4)?,
                    instruction_id: row.try_get(5)?,
                    generation: row.try_get(6)?,
                    epoch: row.try_get(7)?,
                    data: RawValue::from_string(row.try_get(8)?)?,
                })
            })
            .collect()
    }

    pub async fn publish_once(&mut self) -> Result<bool> {
        self.refresh_backlog().await?;
        if !(self.active)() {
            return Ok(false);
        }
        if Instant::now() >= self.purge_at {
            if let Err(error) = self.purge().await {
                let error = format!("{error:#}");
                tracing::warn!(error, "control event purge failed");
            }
            self.purge_at = Instant::now() + PURGE_INTERVAL;
        }
        let batch = self.unpublished().await?;
        let mut published = Vec::new();
        let result = self.publish(&batch, &mut published).await;
        if !published.is_empty() {
            let sql = "UPDATE jammy.control_events SET published_at = now() WHERE seq = ANY($1)";
            let client = self.pool.get().await?;
            let statement = client.prepare_cached(sql).await?;
            client.execute(&statement, &[&published]).await?;
            self.events
                .with_label_values(&["published"])
                .inc_by(published.len() as u64);
        }
        result
    }

    async fn publish(&self, batch: &[Envelope], published: &mut Vec<i64>) -> Result<bool> {
        let stream = &self.settings.stream;
        for event in batch {
            if !(self.active)() {
                return Ok(false);
            }
            let message = PublishMessage::build()
                .message_id(&event.event_id)
                .header("Content-Type", "application/json")
                .header("Jammy-Event-Type", event.event_type.as_str())
                .expected_stream(stream)
                .payload(serde_json::to_vec(event)?.into());
            let subject = format!("jammy.control.{stream}.{}", event.event_type);
            let publish = async { self.jetstream.send_publish(subject, message).await?.await };
            timeout(PUBLISH_TIMEOUT, publish)
                .await
                .context("publish timed out")??;
            published.push(event.seq);
        }
        Ok(batch.len() as i64 == BATCH)
    }

    async fn step(&mut self, prepared: &mut bool) -> Result<bool> {
        if !*prepared {
            self.refresh_backlog().await?;
            timeout(PREPARE_TIMEOUT, self.ensure_stream())
                .await
                .context("control events stream check timed out")??;
            *prepared = true;
        }
        self.publish_once().await
    }

    pub async fn run(mut self) {
        let mut prepared = false;
        loop {
            match self.step(&mut prepared).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => {
                    prepared = false;
                    self.events.with_label_values(&["error"]).inc();
                    let error = format!("{error:#}");
                    tracing::warn!(error, "control event relay failed");
                }
            }
            sleep(INTERVAL).await;
        }
    }
}

fn name_in_use(error: &jetstream::context::CreateStreamError) -> bool {
    use jetstream::context::CreateStreamErrorKind::JetStream;
    matches!(error.kind(), JetStream(api) if api.error_code() == ErrorCode::STREAM_NAME_EXIST)
}

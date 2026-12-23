use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use anyhow::{Result, bail};
use async_nats::Client;
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::{self};
use futures::StreamExt;
use jammy_common::admin::Admin;
use jammy_common::leasefence::FenceError;
use jammy_common::natsx;
use jammy_common::obs::{Metrics, Telemetry, extract_nats};
use opentelemetry::trace::TraceContextExt;
use prometheus::{Gauge, Histogram, IntCounterVec, IntGauge};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span, field};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::health::{Health, Monitor, Source, WarnThrottle};
use crate::settings::Settings;
use crate::sourcedb;
use crate::sourcejs::{Delivery, Limits, process};
use crate::store::{Store, is_fenced};

const FETCH_WAIT: Duration = Duration::from_secs(1);
const IDLE_DELAY: Duration = Duration::from_millis(200);
const RETRY_DELAY: Duration = Duration::from_secs(1);
const ASSET_INTERVAL: Duration = Duration::from_secs(60);
const INFO_INTERVAL: Duration = Duration::from_secs(1);
const DATABASE_CHECK: Duration = Duration::from_secs(2);
const WORKER_STOP_MARGIN: Duration = Duration::from_secs(8);
const FLUSH_STOP_MARGIN: Duration = Duration::from_secs(2);

struct Instruments {
    batches: IntCounterVec,
    commit: Histogram,
    pending: IntGauge,
    lag: Gauge,
}

impl Instruments {
    fn new(metrics: &Metrics) -> Result<Self> {
        Ok(Self {
            batches: metrics.counter(
                "jammy_processor_batches_total",
                "Batches by result.",
                &["result"],
            )?,
            commit: metrics
                .duration(
                    "jammy_processor_commit_duration_seconds",
                    "Commit duration.",
                    &[],
                )?
                .with_label_values::<&str>(&[]),
            pending: metrics.gauge("jammy_processor_consumer_pending", "Pending messages.")?,
            lag: metrics.float_gauge(
                "jammy_processor_lag_seconds",
                "Age of the last processed batch.",
            )?,
        })
    }

    fn record(&self, result: &str, count: u64) {
        if count > 0 {
            self.batches.with_label_values(&[result]).inc_by(count);
        }
    }
}

struct Broker {
    client: Client,
    js: jetstream::Context,
}

struct Worker {
    settings: Settings,
    store: Store,
    health: Health,
    sources: Vec<Source>,
    broker: Option<Broker>,
    instruments: Instruments,
    stop: CancellationToken,
}

async fn pause(stop: &CancellationToken, delay: Duration) {
    let _ = timeout(delay, stop.cancelled()).await;
}

fn batch_span(stream: &str, deliveries: &[Delivery]) -> Span {
    let span = tracing::info_span!(
        "commit",
        otel.name = "processor.commit",
        otel.kind = "consumer",
        otel.status_code = field::Empty,
        messaging.system = "nats",
        messaging.destination.name = stream,
        messaging.batch.message_count = deliveries.len(),
        batch_id = field::Empty,
    );
    for delivery in deliveries {
        let context = extract_nats(&delivery.headers);
        if deliveries.len() == 1 {
            span.record("batch_id", delivery.header("Nats-Msg-Id"));
            let _ = span.set_parent(context);
        } else if context.span().span_context().is_valid() {
            span.add_link(context.span().span_context().clone());
        }
    }
    span
}

impl Worker {
    fn nats_up(&self) -> bool {
        self.broker
            .as_ref()
            .is_none_or(|broker| natsx::connected(&broker.client))
    }

    fn observe(&self) {
        let pending = self
            .sources
            .iter()
            .map(|source| source.pending.load(SeqCst))
            .sum();
        let lag = self
            .sources
            .iter()
            .map(|source| source.lag_ms.load(SeqCst))
            .max();
        self.instruments.pending.set(pending);
        self.instruments
            .lag
            .set(lag.unwrap_or_default() as f64 / 1000.0);
    }

    async fn ready(&self) -> bool {
        if !self.health.reachable.load(SeqCst)
            || !self.health.assets.load(SeqCst)
            || !self.sources.iter().all(|source| source.ready.load(SeqCst))
            || !self.nats_up()
        {
            return false;
        }
        if let Some(broker) = &self.broker {
            for stream in &self.settings.streams {
                if broker.js.get_stream(stream).await.is_err() {
                    return false;
                }
            }
        }
        jammy_common::dbx::ping(&self.store.pool, Duration::from_secs(1)).await
    }

    async fn primary(&self) -> Result<bool> {
        let query = async {
            let client = self.store.acquire().await?;
            let row = client
                .query_one("SELECT NOT pg_is_in_recovery()", &[])
                .await?;
            client.keep();
            Ok(row.get(0))
        };
        match timeout(DATABASE_CHECK, query).await {
            Ok(result) => result,
            Err(_) => bail!("database check timed out"),
        }
    }

    async fn watch_database(self: Arc<Self>) {
        let mut monitor = Monitor::default();
        while !self.stop.is_cancelled() {
            self.health
                .check(&mut monitor, self.primary(), self.store.prepare())
                .await;
            pause(&self.stop, RETRY_DELAY).await;
        }
    }

    async fn refresh_assets(self: Arc<Self>) {
        let mut warn = WarnThrottle::default();
        while !self.stop.is_cancelled() {
            let result = timeout(Duration::from_secs(5), self.store.refresh_assets()).await;
            let error = match result {
                Ok(Ok(())) => {
                    self.health.assets.store(true, SeqCst);
                    if warn.clear() {
                        tracing::info!("Asset cache refresh recovered");
                    }
                    pause(&self.stop, ASSET_INTERVAL).await;
                    continue;
                }
                Ok(Err(error)) => format!("{error:#}"),
                Err(_) => "asset query timed out".to_owned(),
            };
            if warn.allow(&error) {
                if self.health.assets.load(SeqCst) {
                    tracing::warn!(error, "Asset cache refresh failed; using previous cache");
                } else {
                    tracing::warn!(error, "Asset cache load failed; not ready");
                }
            }
            pause(&self.stop, RETRY_DELAY).await;
        }
    }

    async fn flush_state(self: Arc<Self>) {
        let mut ticker = tokio::time::interval(self.settings.state_flush);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                () = self.stop.cancelled() => return,
                _ = ticker.tick() => {}
            }
            if self.store.pending_latest() == 0 {
                continue;
            }
            let span = tracing::info_span!(
                "flush",
                otel.name = "processor.flush",
                otel.status_code = field::Empty
            );
            let result = self.store.flush_latest().instrument(span.clone()).await;
            if let Err(error) = result
                && !is_fenced(&error)
            {
                span.record("otel.status_code", "ERROR");
                span.in_scope(|| {
                    tracing::warn!(error = format!("{error:#}"), "Latest state flush failed")
                });
                pause(&self.stop, RETRY_DELAY).await;
            }
        }
    }

    async fn poll_database(self: Arc<Self>) {
        let source = &self.sources[0];
        while !self.stop.is_cancelled() {
            if !self.health.can_consume(true) {
                source.ready.store(self.health.standby(true), SeqCst);
                pause(&self.stop, RETRY_DELAY).await;
                continue;
            }
            let span = tracing::info_span!(
                "poll",
                otel.name = "processor.poll",
                otel.kind = "consumer",
                otel.status_code = field::Empty
            );
            let started = Instant::now();
            match sourcedb::poll(&self.store, self.settings.fetch)
                .instrument(span.clone())
                .await
            {
                Ok((count, received)) => {
                    source.ready.store(true, SeqCst);
                    source.received(received);
                    if count == 0 {
                        pause(&self.stop, IDLE_DELAY).await;
                    } else {
                        self.instruments.record("ok", 1);
                        self.instruments
                            .commit
                            .observe(started.elapsed().as_secs_f64());
                    }
                }
                Err(error) => {
                    let fenced = is_fenced(&error);
                    source.ready.store(fenced, SeqCst);
                    self.health.commit_failed(fenced);
                    if fenced {
                        self.instruments.record("fenced", 1);
                    } else {
                        self.instruments.record("error", 1);
                        span.record("otel.status_code", "ERROR");
                        span.in_scope(|| {
                            tracing::warn!(
                                error = format!("{error:#}"),
                                "Direct DB processor poll failed"
                            );
                        });
                    }
                    pause(&self.stop, RETRY_DELAY).await;
                }
            }
        }
    }

    async fn bind(&self, js: &jetstream::Context, stream: &str) -> Result<PullConsumer> {
        let config = pull::Config {
            durable_name: Some(self.settings.consumer.clone()),
            ack_policy: AckPolicy::Explicit,
            ack_wait: self.settings.ack_wait,
            max_ack_pending: self.settings.max_pending,
            max_deliver: self.settings.max_deliver,
            filter_subject: format!("jammy.raw.{stream}"),
            ..Default::default()
        };
        Ok(js.create_consumer_on_stream(config, stream).await?)
    }

    async fn fence_allows(&self, source: &Source, stream: &str) -> bool {
        let Some(fence) = &self.store.fence else {
            return true;
        };
        let check = async {
            let client = self.store.acquire().await?;
            let checked = fence.check(&*client).await.map_err(anyhow::Error::from);
            if checked.as_ref().err().is_none_or(is_fenced) {
                client.keep();
            }
            checked
        };
        let error = match timeout(DATABASE_CHECK, check).await {
            Ok(Ok(())) => return true,
            Ok(Err(error)) => error,
            Err(elapsed) => elapsed.into(),
        };
        let fenced = matches!(error.downcast_ref(), Some(FenceError::Fenced));
        if fenced {
            self.health.commit_failed(true);
        } else {
            tracing::warn!(
                stream,
                error = format!("{error:#}"),
                "Write fence check failed"
            );
        }
        source.ready.store(fenced, SeqCst);
        false
    }

    async fn fetch(&self, consumer: &PullConsumer) -> (Vec<Delivery>, Option<String>) {
        let messages = consumer
            .batch()
            .max_messages(self.settings.fetch)
            .expires(FETCH_WAIT)
            .messages()
            .await;
        let mut messages = match messages {
            Ok(messages) => messages,
            Err(error) => return (Vec::new(), Some(error.to_string())),
        };
        let mut deliveries = Vec::with_capacity(self.settings.fetch);
        while let Some(message) = messages.next().await {
            match message {
                Ok(message) => deliveries.push(message.into()),
                Err(error) => return (deliveries, Some(error.to_string())),
            }
        }
        (deliveries, None)
    }

    async fn commit(
        &self,
        source: &Source,
        stream: &str,
        broker: &Broker,
        deliveries: Vec<Delivery>,
    ) -> bool {
        let span = batch_span(stream, &deliveries);
        let limits = Limits {
            max_deliver: self.settings.max_deliver as u64,
            decode: self.settings.decode_limit,
            retry_budget: self.settings.ack_wait / 2,
        };
        let started = Instant::now();
        let outcome = process(&self.store, &broker.client, deliveries, &limits)
            .instrument(span.clone())
            .await;
        self.instruments.record("poison", outcome.poison);
        self.instruments.record("dead_letter", outcome.dead);
        if !outcome.duplicates.is_empty() {
            self.instruments
                .commit
                .observe(started.elapsed().as_secs_f64());
            let duplicates = outcome
                .duplicates
                .iter()
                .filter(|duplicate| **duplicate)
                .count();
            self.instruments.record("duplicate", duplicates as u64);
            self.instruments
                .record("ok", (outcome.duplicates.len() - duplicates) as u64);
        }
        if outcome.last_received.is_some() {
            source.received(outcome.last_received);
        }
        let Some(error) = outcome.error else {
            return true;
        };
        let fenced = is_fenced(&error);
        if outcome.commit_failed {
            self.health.commit_failed(fenced);
        }
        if fenced {
            self.instruments.record("fenced", outcome.failed);
        } else {
            self.instruments.record("error", outcome.failed);
            span.record("otel.status_code", "ERROR");
            span.in_scope(|| {
                tracing::warn!(
                    stream,
                    error = format!("{error:#}"),
                    "JetStream processor batch failed"
                );
            });
        }
        false
    }

    async fn consume(self: Arc<Self>, index: usize) {
        let broker = self.broker.as_ref().expect("jetstream mode has a broker");
        let (source, stream) = (&self.sources[index], self.settings.streams[index].as_str());
        let (mut consumer_warn, mut fetch_warn) =
            (WarnThrottle::default(), WarnThrottle::default());
        let mut consumer: Option<PullConsumer> = None;
        let mut next_info = Instant::now();
        while !self.stop.is_cancelled() {
            let nats_up = self.nats_up();
            let consuming = self.health.can_consume(nats_up);
            let standby = !consuming && self.health.standby(nats_up);
            if !consuming {
                source.ready.store(standby, SeqCst);
            }
            if consumer.is_none() && (consuming || standby) {
                match self.bind(&broker.js, stream).await {
                    Ok(bound) => consumer = Some(bound),
                    Err(error) => {
                        let error = format!("{error:#}");
                        if consumer_warn.allow(&error) {
                            tracing::warn!(stream, error, "JetStream consumer setup failed");
                        }
                        if consuming {
                            source.ready.store(false, SeqCst);
                        }
                    }
                }
            }
            let bound = match &consumer {
                Some(bound) if consuming && self.fence_allows(source, stream).await => bound,
                _ => {
                    pause(&self.stop, RETRY_DELAY).await;
                    continue;
                }
            };
            let (deliveries, error) = self.fetch(bound).await;
            source.ready.store(true, SeqCst);
            let idle = deliveries.is_empty();
            if idle {
                source.lag_ms.store(0, SeqCst);
            } else if !self.commit(source, stream, broker, deliveries).await {
                pause(&self.stop, RETRY_DELAY).await;
                continue;
            }
            if let Some(error) = error {
                if fetch_warn.allow(&error) {
                    tracing::warn!(stream, error, "JetStream fetch failed");
                }
                consumer = None;
                source.ready.store(false, SeqCst);
                pause(&self.stop, RETRY_DELAY).await;
                continue;
            }
            if idle || Instant::now() >= next_info {
                next_info = Instant::now() + INFO_INTERVAL;
                match bound.get_info().await {
                    Ok(info) => {
                        source
                            .observe_pending(info.num_pending as i64 + info.num_ack_pending as i64);
                    }
                    Err(error) => {
                        if !self.stop.is_cancelled() {
                            tracing::warn!(stream, error = %error, "Consumer status unavailable");
                        }
                        consumer = None;
                        source.ready.store(false, SeqCst);
                        pause(&self.stop, RETRY_DELAY).await;
                        continue;
                    }
                }
            }
            if idle {
                pause(&self.stop, IDLE_DELAY).await;
            }
        }
    }
}

pub async fn flush_at_shutdown<F>(
    deadline: Instant,
    mut flush: impl FnMut() -> F,
    pending: impl Fn() -> usize,
) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let mut delay = Duration::from_millis(500);
    loop {
        let error = match tokio::time::timeout_at(deadline, flush()).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) if is_fenced(&error) => return Ok(()),
            Ok(Err(error)) => error,
            Err(elapsed) => elapsed.into(),
        };
        if deadline.saturating_duration_since(Instant::now()) <= delay {
            tracing::error!(
                keys = pending(),
                error = format!("{error:#}"),
                "Latest state not flushed at shutdown"
            );
            return Err(error);
        }
        tracing::warn!(
            error = format!("{error:#}"),
            "Latest state flush failed at shutdown; retrying"
        );
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}

pub async fn run(settings: Settings, stop: CancellationToken) -> Result<()> {
    let telemetry = Telemetry::setup("processor", &settings.common)?;
    settings.log();
    let budget = settings
        .common
        .shutdown_timeout
        .saturating_sub(Duration::from_secs(1));
    let result = serve(settings, &telemetry.metrics, stop, budget).await;
    telemetry.shutdown(Duration::from_secs(1)).await;
    result
}

async fn serve(
    mut settings: Settings,
    metrics: &Metrics,
    stop: CancellationToken,
    budget: Duration,
) -> Result<()> {
    let pool = settings.database.clone().open()?;
    let mut store = Store::new(pool, &settings.consumer, settings.lookback, settings.ratio);
    store.fence = settings.fence.take();
    store.summary_only = settings.common.pipeline_mode == "jetstream";
    store.tx_timeout = (settings.ack_wait / 2).min(Duration::from_secs(10));
    let broker = if store.summary_only {
        metrics.nats_events()?;
        let client = natsx::connect().await?;
        Some(Broker {
            js: jetstream::new(client.clone()),
            client,
        })
    } else {
        None
    };
    let worker = Arc::new(Worker {
        sources: (0..settings.streams.len().max(1))
            .map(|_| Source::default())
            .collect(),
        instruments: Instruments::new(metrics)?,
        health: Health::default(),
        stop: stop.clone(),
        settings,
        store,
        broker,
    });

    let checked = worker.clone();
    let admin = Admin::new(metrics.clone()).check("dependencies", move || {
        let worker = checked.clone();
        async move { worker.ready().await }
    });
    let probe = admin.start(worker.settings.common.admin_port).await?;
    let mut tasks = JoinSet::new();
    tasks.spawn(worker.clone().watch_database());
    tasks.spawn(worker.clone().refresh_assets());
    tasks.spawn(worker.clone().flush_state());
    if worker.broker.is_some() {
        for index in 0..worker.sources.len() {
            tasks.spawn(worker.clone().consume(index));
        }
    } else {
        tasks.spawn(worker.clone().poll_database());
    }

    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            _ = ticker.tick() => worker.observe(),
            Some(ended) = tasks.join_next() => {
                if !stop.is_cancelled() {
                    ended?;
                    bail!("processor worker ended unexpectedly");
                }
            }
        }
    }
    tracing::info!("processor stopping");
    admin.set_draining();
    let stop_by = Instant::now() + budget;
    let drain = async { while tasks.join_next().await.is_some() {} };
    if timeout(budget.saturating_sub(WORKER_STOP_MARGIN), drain)
        .await
        .is_err()
    {
        tracing::warn!(
            "Processor workers still running at shutdown; in-flight commits end by transaction timeout"
        );
    }
    let deadline = Instant::now()
        + stop_by
            .saturating_duration_since(Instant::now())
            .saturating_sub(FLUSH_STOP_MARGIN);
    let result = flush_at_shutdown(
        deadline,
        || worker.store.flush_latest(),
        || worker.store.pending_latest(),
    )
    .await;
    if let Some(broker) = &worker.broker {
        let _ = timeout(Duration::from_secs(1), broker.client.flush()).await;
    }
    probe.shutdown(Duration::from_secs(1)).await;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;
    use std::cell::Cell;

    #[tokio::test(start_paused = true)]
    async fn shutdown_flush_retries_within_deadline() {
        let calls = Cell::new(0);
        let start = Instant::now();
        let flaky = || {
            calls.set(calls.get() + 1);
            let call = calls.get();
            async move {
                if call < 3 {
                    Err(anyhow!("db unavailable"))
                } else {
                    Ok(())
                }
            }
        };
        flush_at_shutdown(start + Duration::from_secs(8), flaky, || 1)
            .await
            .unwrap();
        assert_eq!(
            (calls.get(), start.elapsed()),
            (3, Duration::from_millis(1500))
        );

        let fenced = || async { Err(FenceError::Fenced.into()) };
        flush_at_shutdown(Instant::now() + Duration::from_secs(5), fenced, || 1)
            .await
            .unwrap();

        let start = Instant::now();
        let down = || async { Err(anyhow!("still down")) };
        let error = flush_at_shutdown(start + Duration::from_secs(1), down, || 4)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "still down");
        assert!(start.elapsed() <= Duration::from_secs(1));
    }
}

use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use async_nats::HeaderMap;
use async_nats::jetstream::consumer::pull::Config;
use async_nats::jetstream::consumer::{AckPolicy, Consumer, DeliverPolicy, Info};
use async_nats::jetstream::kv::Store;
use async_nats::jetstream::{AckKind, Context, Message};
use bytes::Bytes;
use chrono::Utc;
use futures::StreamExt;
use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full, Limited};
use jammy_common::codec::decode_batch;
use jammy_common::hmacauth::{
    REPLAY_KEY_ID, REPLAY_RECEIVED_AT_HEADER, replay_headers, sign_replay,
};
use jammy_common::httpclient::{self, HttpClient};
use jammy_common::obs::{Metrics, nats_header};
use prometheus::{IntCounterVec, IntGauge};
use serde::Deserialize;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_util::sync::CancellationToken;

use crate::lease::{Guard, Table};
use crate::selection::{self, Selected};
use crate::settings::Settings;
use crate::store::{self, Receipt};

pub const MAX_DECODED: usize = 64 << 20;
const PATH: &str = "/v1/batches";
const POST_TIMEOUT: Duration = Duration::from_secs(15);
const FETCH_WAIT: Duration = Duration::from_secs(2);
const RESPONSE_LIMIT: usize = 1 << 20;

#[derive(Default, Deserialize)]
#[serde(default)]
struct Answer {
    batch_id: String,
    accepted: i64,
    rejected: i64,
    duplicate: bool,
}

pub struct Sender {
    guard: Guard,
    client: HttpClient,
    targets: Vec<String>,
    secret: Vec<u8>,
    interval: Duration,
    next: Instant,
}

async fn paused(until: Instant, stop: &CancellationToken) -> Result<()> {
    tokio::select! {
        () = stop.cancelled() => bail!("replay canceled"),
        () = sleep_until(until) => Ok(()),
    }
}

impl Sender {
    pub async fn replay(
        &mut self,
        data: &Bytes,
        headers: &HeaderMap,
        seq: u64,
        expected: Option<usize>,
        stop: &CancellationToken,
    ) -> Result<Option<Receipt>> {
        let value = |name| nats_header(headers, name).unwrap_or_default();
        let batch_id = value("Nats-Msg-Id");
        let received_at_ms = value("Jammy-Received-At-Ms").parse().unwrap_or(0);
        ensure!(
            !batch_id.is_empty() && received_at_ms > 0,
            "stream seq {seq} lacks Nats-Msg-Id or Jammy-Received-At-Ms"
        );
        let (batch, _) = decode_batch(
            data.clone(),
            value("Content-Type"),
            value("Content-Encoding"),
            MAX_DECODED,
            MAX_DECODED,
        )
        .with_context(|| format!("stream seq {seq}"))?;
        ensure!(
            batch.batch_id == batch_id,
            "stream seq {seq}: batch_id {:?} differs from Nats-Msg-Id {batch_id:?}",
            batch.batch_id
        );
        let events = batch.events.len();
        if let Some(expected) = expected.filter(|expected| *expected != events) {
            bail!("stream seq {seq}: got {events} events, want {expected}");
        }
        for target in &self.targets {
            paused(self.next, stop).await?;
            self.guard.check().await?;
            self.next = Instant::now() + self.interval;
            let posted_at_ms = Utc::now().timestamp_millis();
            let answer = match self.post(target, data, headers, received_at_ms).await {
                Ok(answer) => answer,
                Err(error) => {
                    let error = format!("{error:#}");
                    tracing::warn!(target, batch_id, error, "Replay POST failed");
                    continue;
                }
            };
            ensure!(
                answer.batch_id == batch_id,
                "target {target} answered for batch {:?}, want {batch_id:?}",
                answer.batch_id
            );
            let counted = |count| (!answer.duplicate).then_some(count);
            return Ok(Some(Receipt {
                seq,
                batch_id: batch_id.to_owned(),
                events,
                target: target.clone(),
                received_at_ms,
                posted_at_ms,
                duplicate: answer.duplicate,
                accepted: counted(answer.accepted),
                rejected: counted(answer.rejected),
                source_sha256: String::new(),
            }));
        }
        Ok(None)
    }

    async fn post(
        &self,
        target: &str,
        body: &Bytes,
        headers: &HeaderMap,
        received_at_ms: i64,
    ) -> Result<Answer> {
        let timestamp = Utc::now().timestamp();
        let signature = sign_replay(&self.secret, timestamp, "POST", PATH, body, received_at_ms);
        let names = replay_headers();
        let mut request = Request::builder()
            .method(Method::POST)
            .uri(format!("{target}{PATH}"))
            .header(
                header::CONTENT_TYPE,
                nats_header(headers, "Content-Type").unwrap_or_default(),
            )
            .header(names.key_id, REPLAY_KEY_ID)
            .header(names.timestamp, timestamp)
            .header(names.signature, signature)
            .header(REPLAY_RECEIVED_AT_HEADER, received_at_ms);
        let encoding = nats_header(headers, "Content-Encoding").unwrap_or_default();
        if !encoding.is_empty() {
            request = request.header(header::CONTENT_ENCODING, encoding);
        }
        let request = request.body(Full::new(body.clone()))?;
        let exchange = async {
            let response = self.client.request(request).await?;
            let status = response.status();
            let body = Limited::new(response.into_body(), RESPONSE_LIMIT);
            let data = body.collect().await.map_err(|error| anyhow!(error))?;
            Ok::<_, anyhow::Error>((status, data.to_bytes()))
        };
        let (status, data) = timeout(POST_TIMEOUT, exchange)
            .await
            .context("POST timed out")??;
        if status != StatusCode::ACCEPTED {
            let text = String::from_utf8_lossy(&data);
            bail!("HTTP {}: {}", status.as_u16(), text.trim());
        }
        serde_json::from_slice(&data).context("decode receipt")
    }
}

enum Source {
    Consumer(Box<Consumer<Config>>),
    Selected(Vec<Selected>),
}

pub struct Replayer {
    pub retry: Duration,
    sender: Sender,
    stream: async_nats::jetstream::stream::Stream,
    receipts: Store,
    source: Source,
    batches: IntCounterVec,
    pending: IntGauge,
}

fn waiting(info: &Info) -> u64 {
    info.num_pending + info.num_ack_pending as u64
}

fn failed(error: async_nats::Error) -> anyhow::Error {
    anyhow!(error)
}

impl Replayer {
    pub async fn new(
        jetstream: &Context,
        settings: &Settings,
        table: Box<dyn Table>,
        metrics: &Metrics,
    ) -> Result<Self> {
        let epoch = settings.selection.as_ref().map(|plan| plan.epoch);
        let guard = Guard::new(table, &settings.holder, epoch);
        guard.check().await?;
        let (stream, receipts) = store::open(jetstream, &settings.stream, &settings.bucket).await?;
        let batches = metrics.counter(
            "jammy_replayer_batches_total",
            "Replayed raw-b batches by result.",
            &["result"],
        )?;
        let pending = metrics.gauge(
            "jammy_replayer_pending",
            "raw-b batches this consumer has not finished.",
        )?;
        let source = match &settings.selection {
            Some(plan) => Source::Selected(plan.batches.clone()),
            None => {
                let consumer = stream
                    .create_consumer(Config {
                        durable_name: Some(settings.consumer.clone()),
                        ack_policy: AckPolicy::Explicit,
                        deliver_policy: DeliverPolicy::All,
                        max_ack_pending: 1,
                        ack_wait: Duration::from_secs(60),
                        ..Default::default()
                    })
                    .await?;
                pending.set(waiting(consumer.cached_info()) as i64);
                Source::Consumer(Box::new(consumer))
            }
        };
        Ok(Self {
            retry: Duration::from_secs(5),
            sender: Sender {
                guard,
                client: httpclient::new()?,
                targets: settings.targets.clone(),
                secret: settings.secret.clone(),
                interval: settings.interval,
                next: Instant::now(),
            },
            stream,
            receipts,
            source,
            batches,
            pending,
        })
    }

    pub async fn run(&mut self, stop: &CancellationToken) -> Result<()> {
        let consumer = match &self.source {
            Source::Consumer(consumer) => consumer.clone(),
            Source::Selected(batches) => {
                let (sender, receipts) = (&mut self.sender, &self.receipts);
                return selection::run(sender, &self.stream, receipts, batches, stop).await;
            }
        };
        while !stop.is_cancelled() {
            let request = consumer.batch().max_messages(1).expires(FETCH_WAIT);
            let mut messages = request.messages().await?;
            let mut received = false;
            while let Some(message) = messages.next().await {
                received = true;
                self.handle(&message.map_err(failed)?, stop).await?;
            }
            if !received {
                let info = consumer.get_info().await?;
                self.pending.set(waiting(&info) as i64);
                if waiting(&info) == 0 {
                    let acked = info.ack_floor.stream_sequence;
                    tracing::info!(acked_stream_seq = acked, "Replay complete");
                    return Ok(());
                }
            }
        }
        bail!("replay canceled")
    }

    async fn handle(&mut self, message: &Message, stop: &CancellationToken) -> Result<()> {
        let info = message.info().map_err(failed)?;
        let (seq, behind) = (info.stream_sequence, info.pending as i64);
        self.pending.set(behind + 1);
        let key = seq.to_string();
        let result = if self.receipts.get(&key).await?.is_some() {
            "reused"
        } else {
            let receipt = self.accepted(message, seq, stop).await?;
            let value = serde_json::to_vec(&receipt)?;
            let stored = self.receipts.put(&key, value.into()).await;
            stored.context("store receipt")?;
            if receipt.duplicate {
                "duplicate"
            } else {
                "accepted"
            }
        };
        self.batches.with_label_values(&[result]).inc();
        message.double_ack().await.map_err(failed)?;
        self.pending.set(behind);
        Ok(())
    }

    async fn accepted(
        &mut self,
        message: &Message,
        seq: u64,
        stop: &CancellationToken,
    ) -> Result<Receipt> {
        let headers = message.headers.clone().unwrap_or_default();
        loop {
            let sent = self
                .sender
                .replay(&message.payload, &headers, seq, None, stop);
            if let Some(receipt) = sent.await? {
                return Ok(receipt);
            }
            tracing::warn!(stream_seq = seq, "No replay target answered 202; retrying");
            tokio::select! {
                () = stop.cancelled() => bail!("replay canceled"),
                () = sleep(self.retry) => {}
            }
            message.ack_with(AckKind::Progress).await.map_err(failed)?;
        }
    }
}

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use deadpool_postgres::Pool;
use futures::{StreamExt, stream};
use jammy_common::dbx::Checkout;
use jammy_common::obs::Metrics;
use jammy_common::timefmt::isoformat;
use jammy_s3::{JSON, Objects, Source};
use prometheus::{IntCounterVec, IntGaugeVec};
use serde::Serialize;
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;

use crate::aws::{self, Target, UploadError, Uploaded};

const UPLOAD_TIMEOUT: Duration = Duration::from_secs(5);
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);
pub const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(2);
const UPLOADS: usize = 8;
const BACKLOG: usize = 60;
const SETTLE: TimeDelta = TimeDelta::seconds(10);
const MINUTE: TimeDelta = TimeDelta::minutes(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

const LOAD: &str = "
SELECT a.tenant_id, a.asset_id, s.count, s.sum / s.count, s.min, s.max, a.profile, l.soc_pct
FROM jammy.summary_1m s
JOIN jammy.assets a ON a.asset_id = s.routing_key AND a.profile = s.profile
LEFT JOIN jammy.latest_state l ON l.routing_key = a.asset_id AND l.profile = a.profile
WHERE s.minute = $1 AND s.count > 0
ORDER BY a.tenant_id, a.asset_id";

#[derive(Clone, Debug, Serialize)]
pub struct Asset {
    pub asset_id: String,
    pub count: i64,
    pub avg_kw: f64,
    pub min_kw: f64,
    pub max_kw: f64,
    #[serde(skip_serializing_if = "is_solar")]
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub soc_pct: Option<f64>,
}

pub fn is_solar(kind: &str) -> bool {
    kind == "solar"
}

#[derive(Clone, Debug, Serialize)]
pub struct TenantView {
    pub tenant_id: String,
    pub minute: String,
    pub assets: Vec<Asset>,
    pub generated_at: String,
}

struct Closed {
    minute: DateTime<Utc>,
    tenants: Vec<TenantView>,
}

struct Secondary {
    target: Target,
    results: IntCounterVec,
    pending: VecDeque<Closed>,
}

#[async_trait]
pub trait Summaries: Send + Sync {
    async fn load(&self, minute: DateTime<Utc>) -> Result<Vec<(String, Asset)>>;
}

#[async_trait]
impl Summaries for Pool {
    async fn load(&self, minute: DateTime<Utc>) -> Result<Vec<(String, Asset)>> {
        let client = Checkout::new(self, ACQUIRE_TIMEOUT).await?;
        let query = client.prepare_cached(LOAD).await?;
        let rows = client.query(&query, &[&minute]).await?;
        client.keep();
        let asset = |row: &tokio_postgres::Row| Asset {
            asset_id: row.get(1),
            count: row.get(2),
            avg_kw: row.get(3),
            min_kw: row.get(4),
            max_kw: row.get(5),
            kind: row.get(6),
            soc_pct: row.get(7),
        };
        Ok(rows.iter().map(|row| (row.get(0), asset(row))).collect())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Outcome {
    Ok,
    Skipped,
    Error,
}

impl Outcome {
    fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Skipped => "skipped",
            Self::Error => "error",
        }
    }
}

pub struct Publisher {
    summaries: Arc<dyn Summaries>,
    store: Option<Arc<dyn Objects>>,
    aws: Option<Secondary>,
    prefix: String,
    results: IntCounterVec,
    last_minute: IntGaugeVec,
    retry: Option<DateTime<Utc>>,
    last: Option<DateTime<Utc>>,
}

pub fn last_closed_minute(now: DateTime<Utc>) -> DateTime<Utc> {
    (now - SETTLE)
        .duration_trunc(MINUTE)
        .expect("minute is a valid duration")
        - MINUTE
}

pub fn next_tick(started: DateTime<Utc>, finished: DateTime<Utc>, interval: Duration) -> Duration {
    let interval = interval.as_secs() as i64;
    let settled = started.timestamp() - SETTLE.num_seconds();
    let next = (settled.div_euclid(interval) + 1) * interval + SETTLE.num_seconds();
    let next = DateTime::from_timestamp(next, 0).unwrap_or(finished);
    (next - finished).to_std().unwrap_or_default()
}

impl Publisher {
    pub fn new(
        summaries: Arc<dyn Summaries>,
        store: Option<Arc<dyn Objects>>,
        prefix: &str,
        metrics: &Metrics,
    ) -> Result<Self> {
        let results = metrics.counter(
            "jammy_portal_publish_total",
            "Portal publications by result.",
            &["result"],
        )?;
        for outcome in [Outcome::Ok, Outcome::Skipped, Outcome::Error] {
            results.with_label_values(&[outcome.label()]);
        }
        let last_minute = metrics.gauge_vec(
            "jammy_portal_publish_last_minute_seconds",
            "Unix time of the last published minute.",
            &[],
        )?;
        Ok(Self {
            summaries,
            store,
            aws: None,
            prefix: prefix.to_owned(),
            results,
            last_minute,
            retry: None,
            last: None,
        })
    }

    pub fn with_aws(mut self, target: Target, metrics: &Metrics) -> Result<Self> {
        self.aws = Some(Secondary {
            target,
            results: metrics.counter(
                "jammy_portal_aws_publish_total",
                "AWS portal uploads by result.",
                &["result"],
            )?,
            pending: VecDeque::new(),
        });
        Ok(self)
    }

    fn target(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        let closed = last_closed_minute(now);
        match (self.retry, self.last) {
            (Some(retry), _) => retry,
            (None, Some(last)) => closed.clamp(last, last + MINUTE),
            (None, None) => closed,
        }
    }

    pub async fn publish(&mut self, now: DateTime<Utc>) -> Outcome {
        let minute = self.target(now);
        self.retry = Some(minute);
        let written = self.write(minute, now).await;
        let label = isoformat(minute);
        let outcome = match written {
            Err(error) => {
                tracing::warn!(
                    minute = label,
                    error = format!("{error:#}"),
                    "portal publication failed"
                );
                Outcome::Error
            }
            Ok((0, _)) => {
                tracing::info!(
                    minute = label,
                    reason = "no summary rows",
                    "portal minute skipped"
                );
                Outcome::Skipped
            }
            Ok((_, outcome @ (Outcome::Skipped | Outcome::Error))) => {
                self.finish(minute);
                outcome
            }
            Ok((tenants, Outcome::Ok)) => {
                self.last_minute
                    .with_label_values::<&str>(&[])
                    .set(minute.timestamp());
                tracing::info!(
                    minute = label,
                    tenants,
                    objects = 2 * tenants,
                    "portal minute published"
                );
                Outcome::Ok
            }
        };
        if outcome != Outcome::Error {
            self.finish(minute);
        }
        self.results.with_label_values(&[outcome.label()]).inc();
        outcome
    }

    fn finish(&mut self, minute: DateTime<Utc>) {
        self.retry = None;
        self.last = Some(minute);
    }

    async fn write(
        &mut self,
        minute: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<(usize, Outcome)> {
        let rows = timeout(QUERY_TIMEOUT, self.summaries.load(minute))
            .await
            .map_err(|_| anyhow!("summary query timed out"))?
            .context("load summaries")?;
        let tenants: Vec<TenantView> = rows
            .chunk_by(|left, right| left.0 == right.0)
            .map(|rows| TenantView {
                tenant_id: rows[0].0.clone(),
                minute: isoformat(minute),
                assets: rows.iter().map(|(_, asset)| asset.clone()).collect(),
                generated_at: isoformat(now),
            })
            .collect();
        let count = tenants.len();
        if count == 0 {
            return Ok((0, Outcome::Skipped));
        }
        let mut stored = Ok(());
        if let Some(store) = &self.store {
            stored = self.upload(&**store, &tenants, minute).await;
        }
        let mut outcome = Outcome::Ok;
        if let Some(aws) = &mut self.aws {
            let result = aws.publish(Closed { minute, tenants }).await;
            if self.store.is_none() {
                outcome = result?;
            } else if stored.is_err() && matches!(result, Ok(Outcome::Ok)) {
                self.finish(minute);
            }
        }
        stored.map(|()| (count, outcome))
    }

    async fn upload(
        &self,
        store: &dyn Objects,
        tenants: &[TenantView],
        minute: DateTime<Utc>,
    ) -> Result<()> {
        let (mut minutes, mut latest) = (Vec::new(), Vec::new());
        for tenant in tenants {
            let body = Bytes::from(serde_json::to_vec(tenant)?);
            let base = format!("{}{}", self.prefix, tenant.tenant_id);
            let key = format!("{base}/1m/{}.json", minute.format("%Y%m%d%H%M"));
            minutes.push((key, body.clone()));
            latest.push((format!("{base}/latest.json"), body));
        }
        put(store, minutes).await?;
        put(store, latest).await
    }

    pub async fn run(
        &mut self,
        interval: Duration,
        drain: Duration,
        stop: &CancellationToken,
        now: impl Fn() -> DateTime<Utc>,
    ) {
        let mut backoff = Duration::from_secs(1);
        while !stop.is_cancelled() {
            let started = now();
            let expired = async {
                stop.cancelled().await;
                sleep(drain).await;
            };
            let outcome = tokio::select! {
                outcome = self.publish(started) => outcome,
                () = expired => return,
            };
            let finished = now();
            let delay = if outcome == Outcome::Error {
                let delay = backoff;
                backoff = (backoff * 2).min(MAX_BACKOFF);
                delay
            } else {
                backoff = Duration::from_secs(1);
                if self.last < Some(last_closed_minute(finished)) {
                    Duration::ZERO
                } else {
                    next_tick(started, finished, interval)
                }
            };
            tokio::select! {
                () = sleep(delay) => {}
                () = stop.cancelled() => {}
            }
        }
    }
}

async fn put(store: &dyn Objects, objects: Vec<(String, Bytes)>) -> Result<()> {
    let results: Vec<Result<()>> = stream::iter(objects)
        .map(|(key, body)| async move {
            let size = body.len() as u64;
            timeout(
                UPLOAD_TIMEOUT,
                store.put(&key, Source::Bytes(body), size, JSON),
            )
            .await
            .unwrap_or_else(|_| Err(anyhow!("upload timed out")))
            .with_context(|| format!("put {key}"))
        })
        .buffer_unordered(UPLOADS)
        .collect()
        .await;
    results.into_iter().collect()
}

impl Secondary {
    async fn publish(&mut self, closed: Closed) -> Result<Outcome> {
        self.pending.retain(|closed| !closed.tenants.is_empty());
        self.pending
            .pop_back_if(|newest| newest.minute == closed.minute);
        self.pending.push_back(closed);
        while self.pending.len() > BACKLOG {
            self.pending.pop_front();
        }
        let deadline = Instant::now() + aws::UPLOAD_TIMEOUT;
        let result = self.drain(deadline).await;
        self.pending.retain(|closed| !closed.tenants.is_empty());
        result
    }

    async fn drain(&mut self, deadline: Instant) -> Result<Outcome> {
        let mut blocked = HashSet::new();
        let newest = self.pending.len() - 1;
        let mut outcome = Outcome::Ok;
        for (index, closed) in self.pending.iter_mut().enumerate() {
            if Instant::now() >= deadline {
                bail!("AWS portal publication timed out");
            }
            let send: Vec<_> = closed
                .tenants
                .iter()
                .filter(|tenant| !blocked.contains(&tenant.tenant_id))
                .collect();
            if !send.is_empty() {
                let result = self.target.upload(&send, closed.minute, deadline).await;
                let label = match &result {
                    Ok(Uploaded::Ok) => Outcome::Ok,
                    Ok(Uploaded::Skipped) => Outcome::Skipped,
                    Err(error) => {
                        tracing::warn!(
                            minute = isoformat(closed.minute),
                            error = %error,
                            "AWS portal publication failed"
                        );
                        Outcome::Error
                    }
                };
                self.results.with_label_values(&[label.label()]).inc();
                match result {
                    Ok(_) if index == newest => outcome = label,
                    Ok(_) => {}
                    Err(UploadError {
                        error,
                        failed: Some(failed),
                    }) => {
                        blocked.extend(failed);
                        let all = closed
                            .tenants
                            .iter()
                            .all(|tenant| blocked.contains(&tenant.tenant_id));
                        if index == newest && all {
                            return Err(error);
                        }
                    }
                    Err(UploadError { error, .. }) => return Err(error),
                }
            }
            closed
                .tenants
                .retain(|tenant| blocked.contains(&tenant.tenant_id));
            if index == newest && !closed.tenants.is_empty() {
                outcome = Outcome::Error;
            }
        }
        Ok(outcome)
    }
}

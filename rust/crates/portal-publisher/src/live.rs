use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use deadpool_postgres::Pool;
use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use jammy_common::dbx::Checkout;
use jammy_common::timefmt::{isoformat, rfc3339};
use serde::Serialize;
use tokio::time::{MissedTickBehavior, interval, timeout};

use crate::aws::{ATTEMPTS, Put, Target, Uploaded, Watermark};
use crate::publish::{ACQUIRE_TIMEOUT, Asset, Summaries, is_solar, last_closed_minute};

const OBJECT: &str = "_live/now.json.gz";
const GZIP: &str = "application/gzip";
const STALE_AFTER: TimeDelta = TimeDelta::seconds(15);
const TIMEOUT: Duration = Duration::from_secs(4);

const CURRENT: &str = "
SELECT a.tenant_id, a.asset_id, s.primary_value, s.event_time, a.profile
FROM jammy.assets a
JOIN jammy.latest_state s ON s.routing_key = a.asset_id AND s.profile = a.profile
ORDER BY a.tenant_id, a.asset_id";

pub struct Current {
    pub tenant_id: String,
    pub asset_id: String,
    pub kw: f64,
    pub at: DateTime<Utc>,
    pub kind: String,
}

#[async_trait]
pub trait Readings: Summaries {
    async fn current(&self) -> Result<Vec<Current>>;
}

#[async_trait]
impl Readings for Pool {
    async fn current(&self) -> Result<Vec<Current>> {
        let client = Checkout::new(self, ACQUIRE_TIMEOUT).await?;
        let query = client.prepare_cached(CURRENT).await?;
        let rows = client.query(&query, &[]).await?;
        client.keep();
        let current = rows.iter().map(|row| Current {
            tenant_id: row.get(0),
            asset_id: row.get(1),
            kw: row.get(2),
            at: row.get(3),
            kind: row.get(4),
        });
        Ok(current.collect())
    }
}

#[derive(Serialize)]
#[serde(untagged)]
enum Entry {
    Fresh(String, f64),
    Stale(String, f64, u8),
    Kind(String, f64, u8, String),
}

#[derive(Serialize)]
struct View {
    epoch: i64,
    as_of: String,
    tenants: BTreeMap<String, Vec<Entry>>,
    minute: String,
    summaries: BTreeMap<String, Vec<Asset>>,
}

fn compress(view: &View) -> Result<Bytes> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&serde_json::to_vec(view)?)?;
    Ok(encoder.finish()?.into())
}

fn watermark(body: &[u8]) -> Result<Watermark> {
    let mut data = Vec::new();
    MultiGzDecoder::new(body).read_to_end(&mut data)?;
    Ok(serde_json::from_slice(&data)?)
}

pub struct Live {
    readings: Arc<dyn Readings>,
    target: Target,
}

impl Live {
    pub fn new(readings: Arc<dyn Readings>, target: Target) -> Self {
        Self { readings, target }
    }

    pub async fn run(&mut self, every: Duration) {
        let mut ticks = interval(every);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            let published = timeout(TIMEOUT, self.publish(Utc::now())).await;
            if let Err(error) = published.context("timed out").flatten() {
                tracing::warn!(
                    error = format!("{error:#}"),
                    "portal live publication failed"
                );
            }
        }
    }

    async fn view(&self, epoch: i64, now: DateTime<Utc>, as_of: DateTime<Utc>) -> Result<View> {
        let mut tenants: BTreeMap<String, Vec<Entry>> = BTreeMap::new();
        for reading in self.readings.current().await? {
            let kw = (reading.kw * 100.0).round() / 100.0;
            let stale = as_of - reading.at > STALE_AFTER;
            let entry = if !is_solar(&reading.kind) {
                Entry::Kind(reading.asset_id, kw, stale.into(), reading.kind)
            } else if stale {
                Entry::Stale(reading.asset_id, kw, 1)
            } else {
                Entry::Fresh(reading.asset_id, kw)
            };
            tenants.entry(reading.tenant_id).or_default().push(entry);
        }
        let minute = last_closed_minute(now);
        let mut summaries: BTreeMap<String, Vec<Asset>> = BTreeMap::new();
        for (tenant, asset) in self.readings.load(minute).await? {
            summaries.entry(tenant).or_default().push(asset);
        }
        Ok(View {
            epoch,
            as_of: rfc3339(&as_of),
            tenants,
            minute: isoformat(minute),
            summaries,
        })
    }

    pub async fn publish(&mut self, now: DateTime<Utc>) -> Result<Uploaded> {
        let store = self.target.store().await?;
        let epoch = store.epoch().await?;
        if epoch == 0 {
            return Ok(Uploaded::Skipped);
        }
        let as_of = now.duration_trunc(TimeDelta::milliseconds(1))?;
        let body = compress(&self.view(epoch, now, as_of).await?)?;
        let key = format!("{}{OBJECT}", self.target.prefix);
        for _ in 0..ATTEMPTS {
            let current = store.get(&key).await?;
            let etag = current.as_ref().map(|(etag, _)| etag.as_str());
            if let Some((_, body)) = &current {
                let previous = watermark(body)?;
                if (epoch, as_of) <= (previous.epoch, previous.as_of) {
                    return Ok(Uploaded::Skipped);
                }
            }
            if store.epoch().await? != epoch {
                return Ok(Uploaded::Skipped);
            }
            if store.put(&key, etag, body.clone(), GZIP).await? == Put::Done {
                return Ok(Uploaded::Ok);
            }
        }
        bail!("portal live conditional write exhausted retries")
    }
}

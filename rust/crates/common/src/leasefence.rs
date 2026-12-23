use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use chrono::{DateTime, Utc};
use deadpool_postgres::GenericClient;
use tokio::time::Instant;

use crate::config::{boolean, lookup, parse_duration};

#[derive(Debug, thiserror::Error)]
pub enum FenceError {
    #[error("database writes are fenced for this site")]
    Fenced,
    #[error(transparent)]
    Database(#[from] tokio_postgres::Error),
}

#[derive(Clone, Copy)]
struct Reading {
    started: Instant,
    until: Instant,
    allowed: bool,
}

pub struct Fence {
    site_id: String,
    max_age: Duration,
    refresh: tokio::sync::Mutex<()>,
    cache: Mutex<Option<Reading>>,
}

fn seconds(name: &str, fallback: &str) -> Result<Duration> {
    let value = lookup(name, fallback)?;
    match parse_duration("_SECONDS", &value) {
        Ok(duration) if !duration.is_zero() => Ok(duration),
        _ => bail!("{name} must be a positive integer"),
    }
}

impl Fence {
    pub fn new(site_id: &str, max_age: Duration) -> Self {
        Self {
            site_id: site_id.to_owned(),
            max_age,
            refresh: tokio::sync::Mutex::default(),
            cache: Mutex::default(),
        }
    }

    pub fn from_env(site_id: &str) -> Result<Option<Self>> {
        if !boolean("WRITE_FENCE", "false").map_err(|error| anyhow!("invalid {error}"))? {
            return Ok(None);
        }
        let max_age = seconds("LEASE_FENCE_SECONDS", "10")?;
        if max_age >= seconds("LEASE_TTL_SECONDS", "15")? {
            bail!("LEASE_FENCE_SECONDS must be less than LEASE_TTL_SECONDS");
        }
        Ok(Some(Self::new(site_id, max_age)))
    }

    fn cached(&self) -> Option<Result<(), FenceError>> {
        let cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        cache
            .filter(|reading| Instant::now() < reading.until)
            .map(|reading| {
                if reading.allowed {
                    Ok(())
                } else {
                    Err(FenceError::Fenced)
                }
            })
    }

    pub async fn check(&self, db: &impl GenericClient) -> Result<(), FenceError> {
        if let Some(result) = self.cached() {
            return result;
        }
        let _refresh = self.refresh.lock().await;
        match self.cached() {
            Some(result) => result,
            None => self.recheck(db).await,
        }
    }

    pub async fn recheck(&self, db: &impl GenericClient) -> Result<(), FenceError> {
        let started = Instant::now();
        let query = db
            .prepare_cached(
                "SELECT holder, fenced, renewed_at, clock_timestamp()
                 FROM jammy.site_lease_state WHERE site_id = $1",
            )
            .await?;
        let row = db.query_opt(&query, &[&self.site_id]).await?;
        let remaining = row.and_then(|row| {
            let (holder, fenced): (bool, bool) = (row.get(0), row.get(1));
            let (renewed, now): (DateTime<Utc>, DateTime<Utc>) = (row.get(2), row.get(3));
            let limit = chrono::Duration::from_std(self.max_age).ok()?;
            let remaining = (limit - (now - renewed)).to_std().ok()?;
            (holder && !fenced && !remaining.is_zero() && started.elapsed() < remaining)
                .then_some(remaining)
        });
        let hold = remaining
            .unwrap_or(Duration::MAX)
            .min(Duration::from_secs(1));
        let reading = Reading {
            started,
            until: started + hold,
            allowed: remaining.is_some(),
        };
        let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        if cache.is_none_or(|previous| previous.started <= started) {
            *cache = Some(reading);
        }
        remaining.map(|_| ()).ok_or(FenceError::Fenced)
    }
}

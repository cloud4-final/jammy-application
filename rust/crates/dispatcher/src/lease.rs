use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::Result;
use async_trait::async_trait;
use chrono::Utc;

pub type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct State {
    pub active: bool,
    pub epoch: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Item {
    pub holder: Option<String>,
    pub epoch: i64,
    pub expires_at: i64,
}

#[async_trait]
pub trait Table: Send + Sync {
    async fn read(&self) -> Result<Option<Item>>;
    async fn create(&self, holder: &str, expires_at: i64) -> Result<Option<i64>>;
    async fn renew(&self, holder: &str, epoch: i64, expires_at: i64) -> Result<bool>;
}

#[derive(Clone)]
pub struct Options {
    pub holder: String,
    pub auto_acquire: bool,
    pub ttl: Duration,
    pub renew: Duration,
    pub fence: Duration,
    pub clock: Clock,
}

#[derive(Default)]
struct Observed {
    renewal: Option<Instant>,
    renewed_epoch: Option<i64>,
}

pub struct Lease {
    table: Box<dyn Table>,
    options: Options,
    observed: tokio::sync::Mutex<Observed>,
    last_tick: Mutex<Option<Instant>>,
}

impl Lease {
    pub fn new(table: Box<dyn Table>, options: Options) -> Self {
        Self {
            table,
            options,
            observed: tokio::sync::Mutex::default(),
            last_tick: Mutex::default(),
        }
    }

    pub fn fence(&self) -> Duration {
        self.options.fence
    }

    pub fn renew_interval(&self) -> Duration {
        self.options.renew.min(self.options.fence / 2)
    }

    pub async fn tick(&self, force: bool) -> Result<(State, Option<Instant>)> {
        let mut observed = self.observed.lock().await;
        let started = Instant::now();
        let state = self.observe(&mut observed, force).await?;
        *self
            .last_tick
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(started);
        Ok((state, observed.renewal))
    }

    async fn observe(&self, observed: &mut Observed, force: bool) -> Result<State> {
        let item = self.table.read().await?;
        let now = Utc::now().timestamp();
        let expires = now + self.options.ttl.as_secs() as i64;
        let holder = &self.options.holder;
        let inactive = |epoch| State {
            active: false,
            epoch,
        };
        let started = (self.options.clock)();
        let Some(item) = item else {
            if !self.options.auto_acquire {
                return Ok(inactive(0));
            }
            let Some(epoch) = self.table.create(holder, expires).await? else {
                return Ok(inactive(0));
            };
            observed.renewal = Some(started);
            observed.renewed_epoch = Some(epoch);
            return Ok(State {
                active: true,
                epoch,
            });
        };
        if item.holder.as_ref() != Some(holder) {
            return Ok(inactive(item.epoch));
        }
        let due = item.expires_at <= now
            || observed.renewal.is_none_or(|renewal| {
                started.saturating_duration_since(renewal) >= self.renew_interval()
            });
        if force || observed.renewed_epoch != Some(item.epoch) || due {
            if !self.table.renew(holder, item.epoch, expires).await? {
                return Ok(inactive(item.epoch));
            }
            observed.renewal = Some(started);
            observed.renewed_epoch = Some(item.epoch);
        }
        Ok(State {
            active: true,
            epoch: item.epoch,
        })
    }

    pub async fn ready(&self) -> bool {
        match self.observed.try_lock() {
            Ok(_idle) => self.table.read().await.is_ok(),
            Err(_) => self
                .last_tick
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some_and(|last| last.elapsed() < self.options.renew),
        }
    }
}

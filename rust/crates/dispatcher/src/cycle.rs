use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::Notify;
use tokio::time::error::Elapsed;
use tokio::time::{Instant, sleep, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::dispatch::Dispatcher;
use crate::leader::{Leader, NotLeader};
use crate::metrics::Instruments;

pub const ERROR_BACKOFF: Duration = Duration::from_secs(1);
const MAX_INSTRUCTIONS: usize = 100;

pub struct Settings {
    pub poll: Duration,
    pub timeout: Duration,
    pub grace: Duration,
    pub tolerance: String,
}

pub struct Cycle {
    leader: Arc<Leader>,
    dispatcher: Arc<Dispatcher>,
    instruments: Instruments,
    settings: Settings,
    pub renew: Arc<Notify>,
    reported: i64,
}

type Staged = Result<(), (&'static str, anyhow::Error)>;

impl Cycle {
    pub fn new(
        leader: Arc<Leader>,
        dispatcher: Arc<Dispatcher>,
        instruments: Instruments,
        settings: Settings,
    ) -> Self {
        Self {
            leader,
            dispatcher,
            instruments,
            settings,
            renew: Arc::default(),
            reported: 0,
        }
    }

    pub async fn run(&mut self, stop: &CancellationToken) {
        while !stop.is_cancelled() {
            let delay = self.cycle(stop).await;
            stop.run_until_cancelled(sleep(delay)).await;
        }
    }

    pub async fn cycle(&mut self, stop: &CancellationToken) -> Duration {
        let mut delay = self.settings.poll;
        let (mut leading, mut active) = (false, false);
        if let Err((stage, error)) = self.step(stop, &mut leading, &mut active).await {
            self.instruments
                .cycle_errors
                .with_label_values(&[stage])
                .inc();
            let text = format!("{error:#}");
            tracing::warn!(stage, error = text, "Dispatch cycle failed");
            let doubtful = matches!(stage, "acquire" | "dispatch")
                || error.is::<NotLeader>()
                || error.is::<Elapsed>()
                || !self.leader.is_held().await;
            if doubtful {
                (leading, active) = (false, false);
                self.leader.release(None).await;
            }
            delay = ERROR_BACKOFF;
        }
        self.observe();
        self.instruments.is_leader.set(leading.into());
        self.instruments.lease_active.set(active.into());
        if !leading || !active {
            self.instruments.pending.set(0);
            self.instruments.oldest.set(0.0);
        }
        delay
    }

    async fn step(
        &mut self,
        stop: &CancellationToken,
        leading: &mut bool,
        active: &mut bool,
    ) -> Staged {
        let at = |stage| move |error: anyhow::Error| (stage, error);
        let elapsed = |stage| move |error: Elapsed| (stage, anyhow::Error::new(error));
        let mut deadline = Instant::now() + self.settings.timeout;
        self.observe();
        let previous = self.reported;
        let acquired = timeout_at(deadline, self.leader.try_acquire())
            .await
            .map_err(elapsed("acquire"))?
            .map_err(at("acquire"))?;
        self.observe();
        let Some(generation) = acquired else {
            return Ok(());
        };
        *leading = true;
        if generation != previous {
            self.renew.notify_one();
        }
        let dispatcher = self.dispatcher.clone();
        *active = dispatcher.lease_state().active && !stop.is_cancelled();
        if !*active {
            return Ok(());
        }
        let mut seen = Vec::new();
        while seen.len() < MAX_INSTRUCTIONS {
            if Instant::now() >= deadline || stop.is_cancelled() {
                break;
            }
            let claimed = dispatcher.dispatch_next(deadline, stop, &seen).await;
            match claimed.map_err(at("dispatch"))? {
                Some(id) => seen.push(id),
                None => break,
            }
        }
        if Instant::now() >= deadline {
            deadline = Instant::now() + self.settings.timeout;
        }
        *active = dispatcher.lease_state().active;
        if !*active {
            return Ok(());
        }
        timeout_at(deadline, dispatcher.expire())
            .await
            .map_err(elapsed("expire"))?
            .map_err(at("expire"))?;
        let (count, oldest) = timeout_at(deadline, dispatcher.backlog())
            .await
            .map_err(elapsed("pending"))?
            .map_err(at("pending"))?;
        self.instruments.pending.set(count);
        self.instruments.oldest.set(oldest);
        timeout_at(deadline, dispatcher.refresh_ranking())
            .await
            .map_err(elapsed("ranking"))?
            .map_err(at("ranking"))?;
        timeout_at(deadline, self.check_compliance())
            .await
            .map_err(elapsed("compliance"))?
            .map_err(at("compliance"))
    }

    async fn check_compliance(&self) -> Result<()> {
        let grace = self.settings.grace.as_secs_f64();
        let sql = include_str!("sql/compliance.sql");
        let rows = self
            .leader
            .query(
                self.leader.generation(),
                sql,
                &[&grace, &self.settings.tolerance],
            )
            .await?;
        for row in rows {
            let verdicts = &self.instruments.verdicts;
            verdicts.with_label_values(&[row.get::<_, &str>(0)]).inc();
        }
        Ok(())
    }

    fn observe(&mut self) {
        let generation = self.leader.generation();
        if generation == self.reported {
            return;
        }
        if self.reported != 0 {
            tracing::info!(generation = self.reported, "Leader lost");
            self.instruments.transition("lost");
        }
        if generation != 0 {
            tracing::info!(generation, "Leader acquired");
            self.instruments.transition("acquired");
        }
        self.reported = generation;
    }
}

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};
use std::time::Duration;

use anyhow::{Result, anyhow};
use chrono::{DateTime, Utc};
use tokio::time::Instant;

use crate::store::is_fenced;

const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(600);
const WARN_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Default)]
pub struct Source {
    pub ready: AtomicBool,
    pub pending: AtomicI64,
    pub lag_ms: AtomicI64,
}

impl Source {
    pub fn received(&self, at: Option<DateTime<Utc>>) {
        let lag = at.map_or(0, |at| (Utc::now() - at).num_milliseconds().max(0));
        self.lag_ms.store(lag, SeqCst);
    }

    pub fn observe_pending(&self, pending: i64) {
        self.pending.store(pending, SeqCst);
        if pending == 0 {
            self.lag_ms.store(0, SeqCst);
        }
    }
}

#[derive(Default)]
pub struct Health {
    pub reachable: AtomicBool,
    pub writable: AtomicBool,
    pub fenced: AtomicBool,
    pub assets: AtomicBool,
}

#[derive(Default)]
pub struct Monitor {
    maintenance: Option<Instant>,
    logged: &'static str,
}

impl Health {
    fn state(&self) -> &'static str {
        if !self.reachable.load(SeqCst) {
            "unreachable"
        } else if self.writable.load(SeqCst) {
            "ok"
        } else if self.fenced.load(SeqCst) {
            "fenced"
        } else {
            "not_writable"
        }
    }

    pub fn can_consume(&self, nats_up: bool) -> bool {
        nats_up
            && self.reachable.load(SeqCst)
            && self.writable.load(SeqCst)
            && self.assets.load(SeqCst)
    }

    pub fn standby(&self, nats_up: bool) -> bool {
        nats_up
            && self.reachable.load(SeqCst)
            && self.fenced.load(SeqCst)
            && self.assets.load(SeqCst)
    }

    pub fn commit_failed(&self, fenced: bool) {
        if fenced {
            self.fenced.store(true, SeqCst);
        }
        self.writable.store(false, SeqCst);
    }

    pub async fn check(
        &self,
        monitor: &mut Monitor,
        primary: impl Future<Output = Result<bool>>,
        prepare: impl Future<Output = Result<()>>,
    ) {
        let cause = self.probe(monitor, primary, prepare).await.err();
        let state = self.state();
        if state == monitor.logged {
            return;
        }
        let previous = std::mem::replace(&mut monitor.logged, state);
        let error = cause.map(|error| format!("{error:#}"));
        if state == "ok" {
            tracing::info!(state, previous, "Database health changed");
        } else {
            tracing::warn!(state, previous, error, "Database health changed");
        }
    }

    async fn probe(
        &self,
        monitor: &mut Monitor,
        primary: impl Future<Output = Result<bool>>,
        prepare: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        let primary = match primary.await {
            Ok(primary) => primary,
            Err(error) => {
                self.reachable.store(false, SeqCst);
                self.writable.store(false, SeqCst);
                monitor.maintenance = None;
                return Err(error);
            }
        };
        self.reachable.store(true, SeqCst);
        if !primary {
            self.writable.store(false, SeqCst);
            return Err(anyhow!("database is in recovery (not primary)"));
        }
        if self.fenced.load(SeqCst) || monitor.maintenance.is_none_or(|at| Instant::now() >= at) {
            match prepare.await {
                Ok(()) => {
                    self.fenced.store(false, SeqCst);
                    monitor.maintenance = Some(Instant::now() + MAINTENANCE_INTERVAL);
                }
                Err(error) if is_fenced(&error) => self.fenced.store(true, SeqCst),
                Err(error) => {
                    self.writable.store(false, SeqCst);
                    monitor.maintenance = None;
                    return Err(error);
                }
            }
        }
        self.writable.store(!self.fenced.load(SeqCst), SeqCst);
        Ok(())
    }
}

#[derive(Default)]
pub struct WarnThrottle {
    last: Option<(Instant, String)>,
}

impl WarnThrottle {
    pub fn allow(&mut self, message: &str) -> bool {
        let now = Instant::now();
        if let Some((at, last)) = &self.last
            && last == message
            && now - *at < WARN_INTERVAL
        {
            return false;
        }
        self.last = Some((now, message.to_owned()));
        true
    }

    pub fn clear(&mut self) -> bool {
        self.last.take().is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jammy_common::leasefence::FenceError;
    use std::future::ready;

    fn fenced() -> anyhow::Error {
        FenceError::Fenced.into()
    }

    #[tokio::test]
    async fn fence_closes_the_gate_until_it_lifts() {
        let (health, mut monitor) = (Health::default(), Monitor::default());
        health.assets.store(true, SeqCst);
        health
            .check(&mut monitor, ready(Ok(true)), ready(Err(fenced())))
            .await;
        assert!(!health.can_consume(true) && health.standby(true) && !health.standby(false));
        health
            .check(&mut monitor, ready(Ok(true)), ready(Ok(())))
            .await;
        assert!(health.can_consume(true) && !health.standby(true));
        health.commit_failed(true);
        assert!(!health.can_consume(true));
        health
            .check(&mut monitor, ready(Ok(true)), ready(Err(fenced())))
            .await;
        assert!(!health.can_consume(true) && health.standby(true));
    }

    #[tokio::test]
    async fn replica_or_unreachable_database_closes_the_gate() {
        let (health, mut monitor) = (Health::default(), Monitor::default());
        health.assets.store(true, SeqCst);
        health
            .check(&mut monitor, ready(Ok(false)), ready(Ok(())))
            .await;
        assert!(health.reachable.load(SeqCst) && !health.can_consume(true));
        health
            .check(&mut monitor, ready(Err(anyhow!("down"))), ready(Ok(())))
            .await;
        assert!(!health.reachable.load(SeqCst));
        health
            .check(
                &mut monitor,
                ready(Ok(true)),
                ready(Err(anyhow!("ddl failed"))),
            )
            .await;
        assert!(health.reachable.load(SeqCst) && !health.can_consume(true));
    }

    #[tokio::test]
    async fn commit_failure_reopens_without_extra_prepare() {
        let (health, mut monitor) = (Health::default(), Monitor::default());
        health.assets.store(true, SeqCst);
        health
            .check(&mut monitor, ready(Ok(true)), ready(Ok(())))
            .await;
        health.commit_failed(false);
        assert!(!health.can_consume(true));
        let never = async { panic!("prepare ran again") };
        health.check(&mut monitor, ready(Ok(true)), never).await;
        assert!(health.can_consume(true));
    }

    #[tokio::test(start_paused = true)]
    async fn throttles_repeated_errors() {
        let mut warn = WarnThrottle::default();
        assert!(warn.allow("a") && !warn.allow("a"));
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(warn.allow("a") && warn.allow("b") && warn.clear() && !warn.clear());
    }

    #[test]
    fn pending_zero_resets_lag() {
        let source = Source::default();
        source.received(Some(Utc::now() - chrono::TimeDelta::seconds(5)));
        source.observe_pending(3);
        assert!(source.lag_ms.load(SeqCst) >= 5000);
        source.observe_pending(0);
        assert_eq!(source.lag_ms.load(SeqCst), 0);
    }
}

use std::future::Future;
use std::time::Duration;

use deadpool_postgres::Pool;
use jammy_common::dbx::Checkout;
use tokio::sync::Mutex;
use tokio::time::Instant;

const QUERY_TIMEOUT: Duration = Duration::from_millis(500);
const CACHE_TIME: Duration = Duration::from_secs(1);

pub trait RenewalAge: Send + Sync {
    fn read(&self) -> impl Future<Output = anyhow::Result<Option<Duration>>> + Send;
}

pub struct Database {
    pub pool: Pool,
    pub site_id: String,
}

impl RenewalAge for Database {
    async fn read(&self) -> anyhow::Result<Option<Duration>> {
        let client = Checkout::new(&self.pool, QUERY_TIMEOUT).await?;
        let row = client
            .query_opt(
                "SELECT EXTRACT(EPOCH FROM clock_timestamp() - renewed_at)::float8
                 FROM jammy.site_lease_state WHERE site_id = $1",
                &[&self.site_id],
            )
            .await?;
        client.keep();
        Ok(row.map(|row| Duration::from_secs_f64(row.get::<_, f64>(0).max(0.0))))
    }
}

#[derive(Default)]
struct State {
    checked_at: Option<Instant>,
    fresh_until: Option<Instant>,
    rejection: Option<String>,
}

pub struct Gate<S> {
    source: S,
    grace: Duration,
    state: Mutex<State>,
}

impl<S: RenewalAge> Gate<S> {
    pub fn new(source: S, grace: Duration) -> Self {
        Self {
            source,
            grace,
            state: Mutex::default(),
        }
    }

    pub async fn check(&self) -> Result<(), String> {
        let mut state = self.state.lock().await;
        let now = Instant::now();
        if state.checked_at.is_none_or(|at| now - at >= CACHE_TIME) {
            state.checked_at = Some(now);
            let stale = || Some("site lease renewal is too old".to_owned());
            state.rejection = match tokio::time::timeout(QUERY_TIMEOUT, self.source.read()).await {
                Ok(Ok(Some(age))) => {
                    state.fresh_until = Some(now + self.grace.saturating_sub(age));
                    if age >= self.grace { stale() } else { None }
                }
                Ok(Ok(None)) => {
                    state.fresh_until = None;
                    stale()
                }
                _ if state.fresh_until.is_some_and(|until| now < until) => None,
                Ok(Err(error)) => Some(format!("{error:#}")),
                Err(_) => Some("lease read timed out".to_owned()),
            };
        }
        state.rejection.clone().map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Clone, Copy)]
    enum Reply {
        Age(u64),
        Missing,
        Fail,
        Hang,
    }

    struct Fake {
        reply: StdMutex<Reply>,
        reads: AtomicUsize,
    }

    impl RenewalAge for Fake {
        async fn read(&self) -> anyhow::Result<Option<Duration>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            let reply = *self.reply.lock().unwrap();
            match reply {
                Reply::Age(seconds) => Ok(Some(Duration::from_secs(seconds))),
                Reply::Missing => Ok(None),
                Reply::Fail => anyhow::bail!("down"),
                Reply::Hang => std::future::pending().await,
            }
        }
    }

    fn gate(reply: Reply) -> Gate<Fake> {
        let source = Fake {
            reply: StdMutex::new(reply),
            reads: AtomicUsize::new(0),
        };
        Gate::new(source, Duration::from_secs(165))
    }

    async fn after(gate: &Gate<Fake>, seconds: u64, reply: Reply) -> bool {
        tokio::time::advance(Duration::from_secs(seconds)).await;
        *gate.source.reply.lock().unwrap() = reply;
        gate.check().await.is_ok()
    }

    #[tokio::test(start_paused = true)]
    async fn follows_renewal_age() {
        assert!(gate(Reply::Age(164)).check().await.is_ok());
        assert!(gate(Reply::Age(165)).check().await.is_err());
        assert!(gate(Reply::Missing).check().await.is_err());
        assert!(gate(Reply::Fail).check().await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn failed_reads_never_extend_the_grace() {
        let gate = gate(Reply::Age(100));
        assert!(gate.check().await.is_ok());
        assert!(after(&gate, 60, Reply::Fail).await);
        assert!(!after(&gate, 5, Reply::Fail).await);
        assert!(!after(&gate, 2, Reply::Age(170)).await);
        assert!(!after(&gate, 2, Reply::Fail).await);
    }

    #[tokio::test(start_paused = true)]
    async fn reads_once_per_second_and_bounds_a_stuck_read() {
        let gate = gate(Reply::Age(1));
        for _ in 0..5 {
            gate.check().await.unwrap();
        }
        assert_eq!(gate.source.reads.load(Ordering::SeqCst), 1);
        let start = Instant::now();
        assert!(after(&gate, 2, Reply::Hang).await);
        assert!(start.elapsed() < Duration::from_secs(3));
    }
}

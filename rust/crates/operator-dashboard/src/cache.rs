use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Error, Result, anyhow};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use tokio::time::{Instant, timeout};

type Outcome<T> = Result<Arc<T>, Arc<Error>>;

struct Entry<T> {
    result: Shared<BoxFuture<'static, Outcome<T>>>,
    expires: Option<Instant>,
}

type Entries<T> = Arc<Mutex<HashMap<&'static str, Entry<T>>>>;

pub struct Cache<T>(Entries<T>);

impl<T> Default for Cache<T> {
    fn default() -> Self {
        Self(Arc::default())
    }
}

async fn guarded<T>(
    key: &'static str,
    limit: Duration,
    query: impl Future<Output = Result<T>>,
) -> Result<T> {
    let query = AssertUnwindSafe(timeout(limit, query)).catch_unwind();
    let Ok(result) = query.await else {
        tracing::error!(key, "cached query panicked");
        return Err(anyhow!("query panicked"));
    };
    result.context("query timed out")?
}

impl<T: Send + Sync + 'static> Cache<T> {
    pub async fn load(
        &self,
        key: &'static str,
        ttl: Duration,
        limit: Duration,
        query: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Outcome<T> {
        let result = {
            let mut entries = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            let current = entries
                .get(key)
                .filter(|entry| !matches!(entry.result.peek(), Some(Err(_))))
                .filter(|entry| entry.expires.is_none_or(|expires| Instant::now() < expires));
            if let Some(entry) = current {
                entry.result.clone()
            } else {
                let shared = self.0.clone();
                let task = tokio::spawn(async move {
                    let result = guarded(key, limit, query).await;
                    let mut entries = shared.lock().unwrap_or_else(PoisonError::into_inner);
                    match (&result, entries.get_mut(key)) {
                        (Ok(_), Some(entry)) => entry.expires = Some(Instant::now() + ttl),
                        _ => {
                            entries.remove(key);
                        }
                    }
                    result.map(Arc::new).map_err(Arc::new)
                });
                let result = task
                    .map(|joined| joined.unwrap_or_else(|error| Err(Arc::new(error.into()))))
                    .boxed()
                    .shared();
                let entry = Entry {
                    result: result.clone(),
                    expires: None,
                };
                entries.insert(key, entry);
                result
            }
        };
        result.await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use tokio::time::{advance, sleep};

    use super::*;

    const TTL: Duration = Duration::from_secs(1);
    const LIMIT: Duration = Duration::from_secs(5);

    #[tokio::test(start_paused = true)]
    async fn shares_one_query_for_a_second() {
        let (cache, runs) = (Cache::default(), Arc::new(AtomicUsize::new(0)));
        let load = |delay| {
            let runs = runs.clone();
            cache.load("/api/ranking", TTL, LIMIT, async move {
                sleep(Duration::from_millis(delay)).await;
                Ok(runs.fetch_add(1, SeqCst))
            })
        };
        let cancelled = timeout(Duration::from_millis(10), load(100)).await;
        assert!(cancelled.is_err());
        let (first, second) = tokio::join!(load(100), load(100));
        assert_eq!((*first.unwrap(), *second.unwrap()), (0, 0));
        advance(Duration::from_millis(900)).await;
        assert_eq!(*load(0).await.unwrap(), 0);
        advance(Duration::from_millis(100)).await;
        assert_eq!(*load(0).await.unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_keep_failures() {
        let cache = Cache::default();
        for _ in 0..2 {
            let failed = cache.load("k", TTL, LIMIT, async { Err(anyhow!("refused")) });
            assert_eq!(failed.await.unwrap_err().to_string(), "refused");
        }
        let panicking = cache.load("k", TTL, LIMIT, async { panic!("boom") });
        assert_eq!(panicking.await.unwrap_err().to_string(), "query panicked");
        let hanging = cache.load("k", TTL, LIMIT, std::future::pending());
        assert_eq!(hanging.await.unwrap_err().to_string(), "query timed out");
        assert_eq!(
            *cache.load("k", TTL, LIMIT, async { Ok(7) }).await.unwrap(),
            7
        );
    }
}

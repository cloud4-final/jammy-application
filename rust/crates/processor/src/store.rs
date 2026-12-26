use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use deadpool_postgres::{Object, Pool, Transaction};
use jammy_common::dbx::Checkout;
use jammy_common::leasefence::{Fence, FenceError};

use crate::fold::{Event, fold, over_capacity};

const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(2);

pub struct Batch {
    pub id: String,
    pub events: Vec<Event>,
    pub source_events_sha256: Option<String>,
}

pub struct Store {
    pub pool: Pool,
    pub consumer: String,
    pub lookback: Duration,
    pub ratio: f64,
    pub fence: Option<Fence>,
    pub summary_only: bool,
    pub tx_timeout: Duration,
    capacities: Mutex<Arc<HashMap<String, f64>>>,
    latest: Mutex<HashMap<String, Event>>,
}

#[async_trait]
pub trait Committer: Send + Sync {
    async fn commit(&self, batches: &[Batch]) -> Result<Vec<bool>>;
}

pub fn is_fenced(error: &anyhow::Error) -> bool {
    matches!(error.downcast_ref::<FenceError>(), Some(FenceError::Fenced))
}

const ENSURE_SUMMARY_PARTITIONS: &str = "
WITH lock AS (SELECT pg_advisory_xact_lock(hashtext('jammy'), hashtext('ensure_partitions'))),
days AS (
    SELECT generate_series(
        date_trunc('day', (now() AT TIME ZONE 'UTC') - make_interval(secs => $1)),
        date_trunc('day', (now() AT TIME ZONE 'UTC') + interval '3 hours'),
        interval '1 day'
    ) AS day_start
)
SELECT format(
    'CREATE TABLE IF NOT EXISTS jammy.%I PARTITION OF jammy.summary_1m FOR VALUES FROM (%L) TO (%L)',
    'summary_1m_' || to_char(day_start, 'YYYYMMDD'),
    day_start AT TIME ZONE 'UTC',
    (day_start + interval '1 day') AT TIME ZONE 'UTC'
)
FROM lock, days
WHERE to_regclass(format('jammy.%I', 'summary_1m_' || to_char(day_start, 'YYYYMMDD'))) IS NULL";

const CLAIM: &str = "
INSERT INTO jammy.processed_batches (consumer, batch_id, source_event_count, source_events_sha256)
SELECT $1, batch_id, event_count, source_digest
FROM unnest($2::text[], $3::integer[], $4::text[]) WITH ORDINALITY AS claim(batch_id, event_count, source_digest, position)
ORDER BY position
ON CONFLICT DO NOTHING RETURNING batch_id";

const SUMMARY: &str = "
INSERT INTO jammy.summary_1m (profile, routing_key, minute, count, sum, min, max)
SELECT * FROM unnest($1::text[], $2::text[], $3::timestamptz[], $4::bigint[],
                     $5::double precision[], $6::double precision[], $7::double precision[])
ON CONFLICT (profile, routing_key, minute) DO UPDATE SET
count = summary_1m.count + EXCLUDED.count, sum = summary_1m.sum + EXCLUDED.sum,
min = LEAST(summary_1m.min, EXCLUDED.min), max = GREATEST(summary_1m.max, EXCLUDED.max)";

const DROPS: &str = "
WITH touched AS (
    SELECT * FROM unnest($1::text[], $2::text[], $3::timestamptz[]) AS k(profile, routing_key, minute)
), means AS (
    SELECT t.profile, t.routing_key, t.minute,
           max(b.sum/b.count) FILTER (WHERE b.minute=t.minute) AS last_mean,
           sum(b.sum)/sum(b.count)::double precision AS window_mean
    FROM touched t JOIN jammy.summary_1m b USING (profile, routing_key)
    WHERE b.minute BETWEEN t.minute - interval '4 minutes' AND t.minute
    GROUP BY t.profile, t.routing_key, t.minute
)
INSERT INTO jammy.incidents (routing_key, profile, kind, window_start, window_end, details)
SELECT routing_key, profile, 'drop', minute - interval '4 minutes', minute + interval '1 minute',
       jsonb_build_object('last_mean', last_mean, 'window_mean', window_mean, 'ratio', $4::double precision)
FROM means WHERE profile NOT IN ('ess', 'datacenter') AND window_mean > 0 AND last_mean <= window_mean * $4
ORDER BY profile, routing_key, minute
ON CONFLICT (routing_key, kind, window_start) DO NOTHING";

const OVER_CAPACITY: &str = "
INSERT INTO jammy.incidents (routing_key, profile, kind, window_start, window_end, details)
SELECT routing_key, profile, 'over_capacity', minute, minute + interval '1 minute',
       jsonb_build_object('power_kw', power, 'capacity_kw', capacity)
FROM unnest($1::text[], $2::text[], $3::timestamptz[], $4::double precision[], $5::double precision[])
     AS over(profile, routing_key, minute, power, capacity)
ON CONFLICT (routing_key, kind, window_start) DO NOTHING";

const LATEST: &str = "
INSERT INTO jammy.latest_state (routing_key, profile, primary_value, event_time, soc_pct)
SELECT * FROM unnest($1::text[], $2::text[], $3::double precision[], $4::timestamptz[], $5::double precision[])
ON CONFLICT (routing_key) DO UPDATE SET
profile=EXCLUDED.profile, primary_value=EXCLUDED.primary_value, event_time=EXCLUDED.event_time,
soc_pct=EXCLUDED.soc_pct, updated_at=now()
WHERE latest_state.event_time < EXCLUDED.event_time";

impl Store {
    pub fn new(pool: Pool, consumer: &str, lookback: Duration, ratio: f64) -> Self {
        Self {
            pool,
            consumer: consumer.to_owned(),
            lookback,
            ratio,
            fence: None,
            summary_only: false,
            tx_timeout: Duration::from_secs(10),
            capacities: Mutex::default(),
            latest: Mutex::default(),
        }
    }

    pub async fn acquire(&self) -> Result<Checkout> {
        Checkout::new(&self.pool, ACQUIRE_TIMEOUT).await
    }

    pub fn settle<T>(
        &self,
        client: Checkout,
        result: Result<Result<T>, tokio::time::error::Elapsed>,
    ) -> Result<T> {
        let result = result.unwrap_or_else(|_| Err(anyhow!("database transaction timed out")));
        if result.as_ref().err().is_none_or(is_fenced) {
            client.keep();
        }
        result
    }

    pub async fn begin<'a>(&self, client: &'a mut Object) -> Result<Transaction<'a>> {
        let tx = client.transaction().await?;
        if let Some(fence) = &self.fence {
            fence.check(&tx).await?;
        }
        Ok(tx)
    }

    pub async fn finish(&self, tx: Transaction<'_>) -> Result<()> {
        if let Some(fence) = &self.fence {
            fence.recheck(&tx).await?;
        }
        Ok(tx.commit().await?)
    }

    pub async fn prepare(&self) -> Result<()> {
        let mut client = self.acquire().await?;
        let work = async {
            let tx = self.begin(&mut client).await?;
            let lookback = self.lookback.as_secs_f64();
            if self.summary_only {
                for row in tx.query(ENSURE_SUMMARY_PARTITIONS, &[&lookback]).await? {
                    tx.batch_execute(row.get(0)).await?;
                }
            } else {
                let ensure = "SELECT jammy.ensure_partitions('3 hours', make_interval(secs => $1))";
                tx.execute(ensure, &[&lookback]).await?;
            }
            tx.execute(
                "DELETE FROM jammy.processed_batches
                 WHERE consumer = $1 AND processed_at < now() - interval '1 day'",
                &[&self.consumer],
            )
            .await?;
            self.finish(tx).await
        };
        let result = tokio::time::timeout(self.tx_timeout, work).await;
        self.settle(client, result)
    }

    pub async fn refresh_assets(&self) -> Result<()> {
        let query = "SELECT asset_id, capacity_kw::double precision FROM jammy.assets WHERE profile = 'solar'";
        let client = self.acquire().await?;
        let rows = client.query(query, &[]).await?;
        client.keep();
        let capacities = rows.iter().map(|row| (row.get(0), row.get(1))).collect();
        *self
            .capacities
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Arc::new(capacities);
        Ok(())
    }

    async fn commit_batches(&self, client: &mut Object, batches: &[Batch]) -> Result<Vec<bool>> {
        let tx = self.begin(client).await?;
        let mut order: Vec<_> = batches.iter().collect();
        order.sort_by(|left, right| left.id.cmp(&right.id));
        let ids: Vec<_> = order.iter().map(|batch| batch.id.as_str()).collect();
        let digests: Vec<_> = order
            .iter()
            .map(|batch| batch.source_events_sha256.as_deref())
            .collect();
        let counts: Vec<_> = order
            .iter()
            .map(|batch| {
                batch
                    .source_events_sha256
                    .as_ref()
                    .map(|_| i32::try_from(batch.events.len()))
                    .transpose()
            })
            .collect::<Result<_, _>>()?;
        let claim = tx.prepare_cached(CLAIM).await?;
        let rows = tx
            .query(&claim, &[&self.consumer, &ids, &counts, &digests])
            .await?;
        let mut claimed: HashSet<&str> = rows.iter().map(|row| row.get(0)).collect();
        let duplicates: Vec<bool> = batches
            .iter()
            .map(|batch| !claimed.remove(batch.id.as_str()))
            .collect();
        self.apply(&tx, fresh(batches, &duplicates)).await?;
        self.finish(tx).await?;
        Ok(duplicates)
    }

    pub async fn apply(
        &self,
        tx: &Transaction<'_>,
        events: impl Iterator<Item = &Event>,
    ) -> Result<()> {
        let buckets = fold(events);
        if buckets.is_empty() {
            return Ok(());
        }
        let profiles: Vec<_> = buckets.keys().map(|key| key.profile).collect();
        let routes: Vec<_> = buckets.keys().map(|key| key.routing_key).collect();
        let minutes: Vec<_> = buckets.keys().map(|key| key.minute).collect();
        let counts: Vec<_> = buckets.values().map(|bucket| bucket.count).collect();
        let sums: Vec<_> = buckets.values().map(|bucket| bucket.sum).collect();
        let mins: Vec<_> = buckets.values().map(|bucket| bucket.min).collect();
        let maxes: Vec<_> = buckets.values().map(|bucket| bucket.max).collect();
        let summary = tx.prepare_cached(SUMMARY).await?;
        tx.execute(
            &summary,
            &[&profiles, &routes, &minutes, &counts, &sums, &mins, &maxes],
        )
        .await?;
        let drops = tx.prepare_cached(DROPS).await?;
        tx.execute(&drops, &[&profiles, &routes, &minutes, &self.ratio])
            .await?;

        let capacities = self
            .capacities
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let over: Vec<_> = buckets
            .iter()
            .filter_map(|(key, bucket)| {
                let capacity = *capacities.get(key.routing_key)?;
                over_capacity(key.profile, bucket.max, capacity)
                    .then_some((key, bucket.max, capacity))
            })
            .collect();
        if !over.is_empty() {
            let profiles: Vec<_> = over.iter().map(|row| row.0.profile).collect();
            let routes: Vec<_> = over.iter().map(|row| row.0.routing_key).collect();
            let minutes: Vec<_> = over.iter().map(|row| row.0.minute).collect();
            let power: Vec<_> = over.iter().map(|row| row.1).collect();
            let limits: Vec<_> = over.iter().map(|row| row.2).collect();
            tx.execute(
                OVER_CAPACITY,
                &[&profiles, &routes, &minutes, &power, &limits],
            )
            .await?;
        }
        Ok(())
    }

    pub fn coalesce_latest<'a>(&self, events: impl IntoIterator<Item = &'a Event>) {
        let mut latest = self.latest.lock().unwrap_or_else(PoisonError::into_inner);
        for event in events {
            match latest.get_mut(&event.routing_key) {
                Some(prior) if event.time > prior.time => prior.clone_from(event),
                Some(_) => {}
                None => {
                    latest.insert(event.routing_key.clone(), event.clone());
                }
            }
        }
    }

    pub fn pending_latest(&self) -> usize {
        self.latest
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    pub async fn flush_latest(&self) -> Result<()> {
        let latest =
            std::mem::take(&mut *self.latest.lock().unwrap_or_else(PoisonError::into_inner));
        if latest.is_empty() {
            return Ok(());
        }
        let mut restore = Restore {
            store: self,
            latest: Some(latest.into_iter().collect()),
        };
        let latest = restore.latest.as_ref().expect("set above");
        let keys: Vec<_> = latest.keys().map(String::as_str).collect();
        let profiles: Vec<_> = latest
            .values()
            .map(|event| event.profile.as_str())
            .collect();
        let values: Vec<_> = latest.values().map(|event| event.value).collect();
        let times: Vec<_> = latest.values().map(|event| event.time).collect();
        let charge: Vec<_> = latest.values().map(|event| event.soc_pct).collect();
        let mut client = self.acquire().await?;
        let work = async {
            let tx = self.begin(&mut client).await?;
            let upsert = tx.prepare_cached(LATEST).await?;
            tx.execute(&upsert, &[&keys, &profiles, &values, &times, &charge])
                .await?;
            self.finish(tx).await
        };
        let result = tokio::time::timeout(self.tx_timeout, work).await;
        self.settle(client, result)?;
        restore.latest = None;
        Ok(())
    }
}

struct Restore<'a> {
    store: &'a Store,
    latest: Option<BTreeMap<String, Event>>,
}

impl Drop for Restore<'_> {
    fn drop(&mut self) {
        if let Some(latest) = self.latest.take() {
            self.store.coalesce_latest(latest.values());
        }
    }
}

fn fresh<'a>(batches: &'a [Batch], duplicates: &'a [bool]) -> impl Iterator<Item = &'a Event> {
    batches
        .iter()
        .zip(duplicates)
        .filter(|(_, duplicate)| !**duplicate)
        .flat_map(|(batch, _)| &batch.events)
}

#[async_trait]
impl Committer for Store {
    async fn commit(&self, batches: &[Batch]) -> Result<Vec<bool>> {
        let mut client = self.acquire().await?;
        let work = self.commit_batches(&mut client, batches);
        let result = tokio::time::timeout(self.tx_timeout, work).await;
        let duplicates = self.settle(client, result)?;
        self.coalesce_latest(fresh(batches, &duplicates));
        Ok(duplicates)
    }
}

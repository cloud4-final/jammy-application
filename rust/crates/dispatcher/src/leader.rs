use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use anyhow::Result;
use deadpool_postgres::Pool;
use jammy_common::dbx::{self, Checkout};
use tokio::sync::{RwLock, RwLockMappedWriteGuard, RwLockReadGuard, RwLockWriteGuard};
use tokio_postgres::Row;
use tokio_postgres::types::ToSql;

const NAMESPACE: &str = "jammy.leader_generation";
const TIMEOUT: Duration = Duration::from_secs(1);

pub type Parameters<'a> = &'a [&'a (dyn ToSql + Sync)];

#[derive(Debug, thiserror::Error)]
#[error("dispatcher does not hold the leader lock")]
pub struct NotLeader;

pub struct Leader {
    pool: Pool,
    name: String,
    holder: String,
    slot: RwLock<Option<Checkout>>,
    generation: AtomicI64,
}

impl Leader {
    pub fn new(pool: Pool, name: &str, holder: &str) -> Self {
        Self {
            pool,
            name: name.to_owned(),
            holder: holder.to_owned(),
            slot: RwLock::default(),
            generation: AtomicI64::default(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn generation(&self) -> i64 {
        self.generation.load(Ordering::Acquire)
    }

    pub async fn try_acquire(&self) -> Result<Option<i64>> {
        if self.is_held().await {
            return Ok(Some(self.generation()));
        }
        let mut client = Checkout::new(&self.pool, TIMEOUT).await?;
        let transaction = client.transaction().await?;
        let lock = "SELECT pg_try_advisory_lock(hashtext($1), hashtext($2))";
        let row = transaction
            .query_one(lock, &[&NAMESPACE, &self.name])
            .await?;
        if !row.get::<_, bool>(0) {
            transaction.rollback().await?;
            client.keep();
            return Ok(None);
        }
        let row = transaction
            .query_one(include_str!("sql/lead.sql"), &[&self.name, &self.holder])
            .await?;
        transaction.commit().await?;
        let generation = row.get(0);
        let mut slot = self.slot.write().await;
        *slot = Some(client);
        self.generation.store(generation, Ordering::Release);
        Ok(Some(generation))
    }

    async fn shared(&self, generation: i64) -> Result<RwLockReadGuard<'_, Checkout>, NotLeader> {
        let slot = self.slot.read().await;
        if generation != self.generation() {
            return Err(NotLeader);
        }
        RwLockReadGuard::try_map(slot, Option::as_ref).map_err(|_| NotLeader)
    }

    pub async fn exclusive(
        &self,
        generation: i64,
    ) -> Result<RwLockMappedWriteGuard<'_, Checkout>, NotLeader> {
        let slot = self.slot.write().await;
        if generation != self.generation() {
            return Err(NotLeader);
        }
        RwLockWriteGuard::try_map(slot, Option::as_mut).map_err(|_| NotLeader)
    }

    pub async fn query(
        &self,
        generation: i64,
        sql: &str,
        parameters: Parameters<'_>,
    ) -> Result<Vec<Row>> {
        let client = self.shared(generation).await?;
        let statement = client.prepare_cached(sql).await?;
        Ok(client.query(&statement, parameters).await?)
    }

    pub async fn execute(
        &self,
        generation: i64,
        sql: &str,
        parameters: Parameters<'_>,
    ) -> Result<u64> {
        let client = self.shared(generation).await?;
        let statement = client.prepare_cached(sql).await?;
        Ok(client.execute(&statement, parameters).await?)
    }

    pub async fn is_held(&self) -> bool {
        let generation = self.generation();
        if generation == 0 {
            return false;
        }
        let answered = match self.shared(generation).await {
            Ok(client) => client.simple_query("SELECT 1").await.is_ok(),
            Err(NotLeader) => return false,
        };
        if !answered {
            self.release(Some(generation)).await;
        }
        answered
    }

    pub async fn ready(&self) -> bool {
        if self.pool.status().max_size > 1 {
            return dbx::ping(&self.pool, Duration::from_secs(2)).await;
        }
        self.is_held().await
            || dbx::ping(&self.pool, Duration::from_millis(500)).await
            || self.is_held().await
    }

    pub async fn release(&self, generation: Option<i64>) {
        let mut slot = self.slot.write().await;
        if generation.is_some_and(|generation| generation != self.generation()) {
            return;
        }
        self.generation.store(0, Ordering::Release);
        if let Some(client) = slot.take() {
            let unlock = "SELECT pg_advisory_unlock(hashtext($1), hashtext($2))";
            let parameters: Parameters<'_> = &[&NAMESPACE, &self.name];
            let _ = tokio::time::timeout(TIMEOUT, client.query(unlock, parameters)).await;
        }
    }
}

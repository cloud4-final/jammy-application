use std::time::Duration;

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use deadpool_postgres::{Pool, Transaction};
use jammy_common::dbx::Checkout;
use jammy_common::instruction::Instruction;
use jammy_common::leasefence::{Fence, FenceError};
use jammy_common::timefmt::isoformat;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio_postgres::{IsolationLevel, Row};

const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(2);
const QUERY_TIMEOUT: Duration = Duration::from_secs(5);

const INSERT: &str = "
WITH context AS (
    SELECT $1::text AS site_id, $2::boolean AS events, $3::text[] AS routing_keys
), inserted AS (
    INSERT INTO jammy.instructions (
        instruction_id, body, body_sha256, target_reduction_kw,
        valid_from, valid_until, status, source, lease_epoch,
        idempotency_key_id, idempotency_key
    )
    VALUES ($4, $5, $6, $7::text::numeric, $8, $9, 'accepted', 'https', $10, $11, $12)
    ON CONFLICT DO NOTHING
    RETURNING *
), event AS (
    INSERT INTO jammy.control_events (event_type, site_id, instruction_id, epoch, data)
    SELECT 'instruction.received', site_id, instruction_id, lease_epoch,
           jsonb_build_object(
               'status', status, 'source', source,
               'target_reduction_kw', target_reduction_kw::text,
               'valid_from', jammy.rfc3339_ms(valid_from),
               'valid_until', jammy.rfc3339_ms(valid_until),
               'routing_keys', routing_keys, 'body_sha256', body_sha256
           )
    FROM inserted, context WHERE events
)
SELECT instruction_id, status, received_at FROM inserted";

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("conflict")]
    Conflict,
    #[error("stale_epoch")]
    StaleEpoch,
    #[error("database writes are fenced for this site")]
    Fenced,
    #[error("{0:#}")]
    Failed(anyhow::Error),
}

impl From<anyhow::Error> for StoreError {
    fn from(error: anyhow::Error) -> Self {
        Self::Failed(error)
    }
}

impl From<tokio_postgres::Error> for StoreError {
    fn from(error: tokio_postgres::Error) -> Self {
        Self::Failed(error.into())
    }
}

impl From<FenceError> for StoreError {
    fn from(error: FenceError) -> Self {
        match error {
            FenceError::Fenced => Self::Fenced,
            FenceError::Database(error) => error.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Receipt {
    pub instruction_id: String,
    pub status: String,
    pub received_at: String,
}

impl From<&Row> for Receipt {
    fn from(row: &Row) -> Self {
        Self {
            instruction_id: row.get(0),
            status: row.get(1),
            received_at: isoformat(row.get(2)),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Command {
    pub command_id: String,
    pub asset_id: String,
    pub reduction_kw: String,
    pub status: String,
    pub generation: i64,
    pub epoch: i64,
    pub sent_at: Option<String>,
    pub acked_at: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Detail {
    #[serde(flatten)]
    pub receipt: Receipt,
    pub target_reduction_kw: String,
    pub valid_from: String,
    pub valid_until: String,
    pub commands: Vec<Command>,
}

pub struct Submission {
    pub instruction: Instruction,
    pub body: Vec<u8>,
    pub lease_epoch: Option<i64>,
    pub key_id: String,
    pub idempotency_key: Option<String>,
}

pub enum Stored {
    Created(Receipt),
    Existing(Receipt),
}

#[async_trait]
pub trait Store: Send + Sync {
    async fn submit(&self, submission: Submission) -> Result<Stored, StoreError>;
    async fn detail(&self, id: &str) -> Result<Option<Detail>, StoreError>;
}

pub struct Repo {
    pool: Pool,
    site_id: String,
    events: bool,
    fence: Option<Fence>,
}

impl Repo {
    pub fn new(pool: Pool, site_id: &str, events: bool, fence: Option<Fence>) -> Self {
        Self {
            pool,
            site_id: site_id.to_owned(),
            events,
            fence,
        }
    }

    async fn check_epoch(&self, tx: &Transaction<'_>, epoch: i64) -> Result<(), StoreError> {
        let query = tx
            .prepare_cached("SELECT epoch FROM jammy.site_lease_state WHERE site_id = $1 FOR SHARE")
            .await?;
        match tx.query_opt(&query, &[&self.site_id]).await? {
            Some(row) if epoch < row.get(0) => Err(StoreError::StaleEpoch),
            _ => Ok(()),
        }
    }

    async fn write(&self, tx: &Transaction<'_>, new: &Submission) -> Result<Stored, StoreError> {
        if let Some(epoch) = new.lease_epoch {
            self.check_epoch(tx, epoch).await?;
        }
        let instruction = &new.instruction;
        let hash = hex::encode(Sha256::digest(&new.body));
        let key_id = new.idempotency_key.as_ref().map(|_| &new.key_id);
        let insert = tx.prepare_cached(INSERT).await?;
        let inserted = tx
            .query_opt(
                &insert,
                &[
                    &self.site_id,
                    &self.events,
                    &instruction.routing_keys,
                    &instruction.id,
                    &new.body,
                    &hash,
                    &instruction.target_kw,
                    &instruction.valid_from,
                    &instruction.valid_until,
                    &new.lease_epoch,
                    &key_id,
                    &new.idempotency_key,
                ],
            )
            .await?;
        if let Some(row) = inserted {
            return Ok(Stored::Created(Receipt::from(&row)));
        }
        if let Some(key) = &new.idempotency_key {
            let query = tx
                .prepare_cached(
                    "SELECT instruction_id, status, received_at FROM jammy.instructions
                     WHERE idempotency_key_id = $1 AND idempotency_key = $2",
                )
                .await?;
            if let Some(row) = tx.query_opt(&query, &[&new.key_id, key]).await? {
                return Ok(Stored::Existing(Receipt::from(&row)));
            }
        }
        let query = tx
            .prepare_cached(
                "SELECT instruction_id, status, received_at, body_sha256
                 FROM jammy.instructions WHERE instruction_id = $1",
            )
            .await?;
        match tx.query_opt(&query, &[&instruction.id]).await? {
            Some(row) if row.get::<_, String>(3) == hash => {
                Ok(Stored::Existing(Receipt::from(&row)))
            }
            _ => Err(StoreError::Conflict),
        }
    }

    async fn transact(
        &self,
        client: &mut Checkout,
        submission: &Submission,
    ) -> Result<Stored, StoreError> {
        let tx = client.transaction().await?;
        let work = async {
            if let Some(fence) = &self.fence {
                fence.check(&tx).await?;
            }
            let stored = self.write(&tx, submission).await?;
            if let Some(fence) = &self.fence {
                fence.recheck(&tx).await?;
            }
            Ok(stored)
        };
        match work.await {
            Ok(stored) => {
                tx.commit().await?;
                Ok(stored)
            }
            Err(StoreError::Failed(error)) => Err(StoreError::Failed(error)),
            Err(refused) => {
                tx.rollback().await?;
                Err(refused)
            }
        }
    }
}

fn timed_out() -> StoreError {
    StoreError::Failed(anyhow!("database transaction timed out"))
}

#[async_trait]
impl Store for Repo {
    async fn submit(&self, submission: Submission) -> Result<Stored, StoreError> {
        let mut client = Checkout::new(&self.pool, ACQUIRE_TIMEOUT).await?;
        let work = self.transact(&mut client, &submission);
        let result = tokio::time::timeout(QUERY_TIMEOUT, work)
            .await
            .map_err(|_| timed_out())?;
        if !matches!(result, Err(StoreError::Failed(_))) {
            client.keep();
        }
        result
    }

    async fn detail(&self, id: &str) -> Result<Option<Detail>, StoreError> {
        let mut client = Checkout::new(&self.pool, ACQUIRE_TIMEOUT).await?;
        let work = async {
            let tx = client
                .build_transaction()
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(true)
                .start()
                .await?;
            let query = tx
                .prepare_cached(
                    "SELECT instruction_id, status, received_at, target_reduction_kw::text,
                            valid_from, valid_until
                     FROM jammy.instructions WHERE instruction_id = $1",
                )
                .await?;
            let found = tx.query_opt(&query, &[&id]).await?;
            let mut commands = Vec::new();
            if found.is_some() {
                let query = tx
                    .prepare_cached(
                        "SELECT command_id::text, asset_id, reduction_kw::text, status,
                                generation, epoch, sent_at, acked_at
                         FROM jammy.commands WHERE instruction_id = $1 ORDER BY asset_id",
                    )
                    .await?;
                commands = tx.query(&query, &[&id]).await?;
            }
            tx.commit().await?;
            Ok::<_, tokio_postgres::Error>((found, commands))
        };
        let (found, commands) = tokio::time::timeout(QUERY_TIMEOUT, work)
            .await
            .map_err(|_| timed_out())??;
        client.keep();
        Ok(found.map(|row| Detail {
            receipt: Receipt::from(&row),
            target_reduction_kw: row.get(3),
            valid_from: isoformat(row.get(4)),
            valid_until: isoformat(row.get(5)),
            commands: commands.iter().map(command).collect(),
        }))
    }
}

fn command(row: &Row) -> Command {
    Command {
        command_id: row.get(0),
        asset_id: row.get(1),
        reduction_kw: row.get(2),
        status: row.get(3),
        generation: row.get(4),
        epoch: row.get(5),
        sent_at: row.get::<_, Option<_>>(6).map(isoformat),
        acked_at: row.get::<_, Option<_>>(7).map(isoformat),
    }
}

use std::time::Duration;

use async_trait::async_trait;
use chrono::DateTime;
use deadpool_postgres::{Pool, Transaction};
use futures::pin_mut;
use jammy_common::dbx::{self, Checkout};
use jammy_common::leasefence::Fence;
use prost::Message;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;

use crate::server::{Backend, Batch, StoreError};

pub struct Sink {
    pub pool: Pool,
    pub max_past: Duration,
    pub fence: Option<Fence>,
}

impl Sink {
    async fn check_fence(&self, tx: &Transaction<'_>, cached: bool) -> anyhow::Result<()> {
        match &self.fence {
            Some(fence) if cached => fence.check(tx).await?,
            Some(fence) => fence.recheck(tx).await?,
            None => {}
        }
        Ok(())
    }

    async fn write(&self, batch: &Batch) -> anyhow::Result<bool> {
        let mut client = Checkout::new(&self.pool, Duration::from_secs(2)).await?;
        let tx = client.transaction().await?;
        self.check_fence(&tx, true).await?;
        let claimed = tx
            .execute(
                "INSERT INTO jammy.processed_batches (consumer, batch_id)
                 VALUES ('ingest', $1) ON CONFLICT DO NOTHING",
                &[&batch.envelope.batch_id],
            )
            .await?;
        if claimed == 1 {
            copy_accepted(&tx, batch).await?;
            copy_rejected(&tx, batch).await?;
        }
        self.check_fence(&tx, false).await?;
        tx.commit().await?;
        client.keep();
        Ok(claimed == 0)
    }
}

async fn copy_accepted(tx: &Transaction<'_>, batch: &Batch) -> anyhow::Result<()> {
    if batch.verdict.accepted.is_empty() {
        return Ok(());
    }
    let sink = tx
        .copy_in(
            "COPY jammy.raw_events (event_id, routing_key, profile, schema_version, event_time,
             received_at, ingest_id, primary_value, payload) FROM STDIN BINARY",
        )
        .await?;
    let types = [
        Type::TEXT,
        Type::TEXT,
        Type::TEXT,
        Type::INT4,
        Type::TIMESTAMPTZ,
        Type::TIMESTAMPTZ,
        Type::TEXT,
        Type::FLOAT8,
        Type::BYTEA,
    ];
    let writer = BinaryCopyInWriter::new(sink, &types);
    pin_mut!(writer);
    for (index, value) in batch
        .verdict
        .accepted
        .iter()
        .zip(&batch.verdict.primary_values)
    {
        let event = &batch.envelope.events[*index];
        let time = DateTime::from_timestamp_millis(event.event_time_unix_ms)
            .ok_or_else(|| anyhow::anyhow!("event time out of range"))?;
        writer
            .as_mut()
            .write(&[
                &event.event_id,
                &event.routing_key,
                &event.profile,
                &(event.schema_version as i32),
                &time,
                &batch.received_at,
                &batch.ingest_id,
                value,
                &event.payload.as_ref(),
            ])
            .await?;
    }
    writer.finish().await?;
    Ok(())
}

async fn copy_rejected(tx: &Transaction<'_>, batch: &Batch) -> anyhow::Result<()> {
    if batch.verdict.rejected.is_empty() {
        return Ok(());
    }
    let sink = tx
        .copy_in("COPY jammy.quarantine (received_at, ingest_id, batch_id, reason, raw) FROM STDIN BINARY")
        .await?;
    let types = [
        Type::TIMESTAMPTZ,
        Type::TEXT,
        Type::TEXT,
        Type::TEXT,
        Type::BYTEA,
    ];
    let writer = BinaryCopyInWriter::new(sink, &types);
    pin_mut!(writer);
    for (index, reason) in &batch.verdict.rejected {
        let raw = batch.envelope.events[*index].encode_to_vec();
        writer
            .as_mut()
            .write(&[
                &batch.received_at,
                &batch.ingest_id,
                &batch.envelope.batch_id,
                reason,
                &raw,
            ])
            .await?;
    }
    writer.finish().await?;
    Ok(())
}

#[async_trait]
impl Backend for Sink {
    async fn prepare(&self) -> anyhow::Result<()> {
        let mut client = Checkout::new(&self.pool, Duration::from_secs(5)).await?;
        let tx = client.transaction().await?;
        self.check_fence(&tx, true).await?;
        tx.execute(
            "SELECT jammy.ensure_partitions('3 hours', make_interval(secs => $1))",
            &[&self.max_past.as_secs_f64()],
        )
        .await?;
        tx.execute(
            "DELETE FROM jammy.processed_batches
             WHERE consumer = 'ingest' AND processed_at < now() - interval '1 day'",
            &[],
        )
        .await?;
        self.check_fence(&tx, false).await?;
        tx.commit().await?;
        client.keep();
        Ok(())
    }

    async fn check(&self) -> bool {
        dbx::ping(&self.pool, Duration::from_secs(2)).await
    }

    async fn store(&self, batch: &Batch) -> Result<bool, StoreError> {
        self.write(batch)
            .await
            .map_err(|error| StoreError::Failed(format!("{error:#}")))
    }
}

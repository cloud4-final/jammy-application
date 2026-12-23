use std::collections::HashSet;
use std::io::Read;

use anyhow::{Context, Result, bail, ensure};
use async_nats::jetstream::kv::Store;
use async_nats::jetstream::message::StreamMessage;
use async_nats::jetstream::stream::Stream;
use futures::{StreamExt, TryStreamExt};
use jammy_common::obs::nats_header;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::replay::{MAX_DECODED, Sender};
use crate::store::Receipt;

const PLAN_LIMIT: u64 = 1 << 20;
const READERS: usize = 8;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selected {
    pub seq: u64,
    pub batch_id: String,
    pub sha256: String,
    pub events: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    stream: String,
    batches: Vec<Selected>,
}

pub fn read(file: impl Read, stream: &str) -> Result<Vec<Selected>> {
    let mut data = Vec::new();
    let read = file.take(PLAN_LIMIT + 1).read_to_end(&mut data);
    if read.is_err() || data.len() as u64 > PLAN_LIMIT {
        bail!("cannot read bounded replay selection");
    }
    let plan: Plan = serde_json::from_slice(&data).context("invalid replay selection")?;
    ensure!(
        plan.stream == stream && !plan.batches.is_empty(),
        "selection must contain one document with the configured stream and at least one batch"
    );
    let (mut previous, mut ids) = (0, HashSet::new());
    for batch in &plan.batches {
        let digest = hex::decode(&batch.sha256).unwrap_or_default();
        ensure!(
            batch.seq > previous
                && !batch.batch_id.is_empty()
                && ids.insert(&batch.batch_id)
                && batch.events >= 1
                && digest.len() == 32
                && hex::encode(digest) == batch.sha256,
            "invalid or repeated selection entry at stream seq {}",
            batch.seq
        );
        previous = batch.seq;
    }
    Ok(plan.batches)
}

async fn source(stream: &Stream, batch: &Selected) -> Result<StreamMessage> {
    let seq = batch.seq;
    let message = stream
        .get_raw_message(seq)
        .await
        .with_context(|| format!("get selected seq {seq}"))?;
    ensure!(
        message.sequence == seq
            && nats_header(&message.headers, "Nats-Msg-Id") == Some(&batch.batch_id)
            && hex::encode(Sha256::digest(&message.payload)) == batch.sha256,
        "selected seq {seq} does not match its original batch and SHA-256"
    );
    Ok(message)
}

async fn verified(stream: &Stream, batches: &[Selected]) -> Result<Vec<StreamMessage>> {
    let mut reads =
        futures::stream::iter(batches.iter().map(|batch| source(stream, batch))).buffered(READERS);
    let (mut messages, mut total) = (Vec::with_capacity(batches.len()), 0);
    while let Some(message) = reads.try_next().await? {
        total += message.payload.len();
        ensure!(
            total <= MAX_DECODED,
            "selected replay payloads exceed 64 MiB; split the selection"
        );
        messages.push(message);
    }
    Ok(messages)
}

fn complete(receipt: &Receipt, batch: &Selected) -> bool {
    if receipt.duplicate {
        return receipt.accepted.is_none() && receipt.rejected.is_none();
    }
    receipt.accepted == Some(batch.events as i64) && receipt.rejected == Some(0)
}

fn matches(receipt: &Receipt, batch: &Selected) -> bool {
    receipt.seq == batch.seq
        && receipt.batch_id == batch.batch_id
        && receipt.events == batch.events
        && receipt.source_sha256 == batch.sha256
        && complete(receipt, batch)
}

async fn send(
    sender: &mut Sender,
    receipts: &Store,
    message: &StreamMessage,
    batch: &Selected,
    stop: &CancellationToken,
) -> Result<()> {
    let (seq, batch_id) = (batch.seq, &batch.batch_id);
    if let Some(value) = receipts.get(seq.to_string()).await? {
        let stored = serde_json::from_slice(&value);
        ensure!(
            stored.is_ok_and(|receipt| matches(&receipt, batch)),
            "receipt at seq {seq} does not match selected batch"
        );
        tracing::info!(stream_seq = seq, batch_id, "Selected replay reused receipt");
        return Ok(());
    }
    let mut receipt = sender
        .replay(
            &message.payload,
            &message.headers,
            seq,
            Some(batch.events),
            stop,
        )
        .await
        .with_context(|| format!("replay selected seq {seq}"))?
        .with_context(|| format!("replay selected seq {seq}: no target answered 202"))?;
    ensure!(
        complete(&receipt, batch),
        "selected seq {seq} was not fully accepted; reconcile A before retry"
    );
    receipt.source_sha256.clone_from(&batch.sha256);
    let value = serde_json::to_vec(&receipt)?;
    receipts
        .create(seq.to_string(), value.into())
        .await
        .with_context(|| format!("create selected receipt for seq {seq}"))?;
    tracing::info!(
        stream_seq = seq,
        batch_id,
        events = batch.events,
        source_sha256 = batch.sha256,
        duplicate = receipt.duplicate,
        accepted = receipt.accepted,
        rejected = receipt.rejected,
        "Selected replay receipt stored"
    );
    Ok(())
}

pub async fn run(
    sender: &mut Sender,
    stream: &Stream,
    receipts: &Store,
    batches: &[Selected],
    stop: &CancellationToken,
) -> Result<()> {
    let messages = verified(stream, batches).await?;
    for (message, batch) in messages.iter().zip(batches) {
        send(sender, receipts, message, batch, stop).await?;
    }
    Ok(())
}

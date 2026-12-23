use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::pin::pin;

use anyhow::{Context, Result, ensure};
use async_nats::jetstream::kv::Store;
use async_nats::jetstream::stream::{RawMessageErrorKind, Stream};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use futures::{StreamExt, TryStreamExt};
use jammy_common::codec::decode_batch;
use jammy_common::obs::nats_header;
use jammy_common::{dbx, flags, natsx};
use parquet::column::reader::ColumnReader;
use parquet::file::reader::{FileReader, SerializedFileReader};

use crate::replay::MAX_DECODED;
use crate::settings;
use crate::store::{self, Receipt};

const BATCHES: usize = 8;
const FILES: usize = 4;
const ROWS: usize = 8192;

pub type Archived = HashSet<Box<[u8]>>;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Verdict {
    Ok,
    Missing,
    Unverified,
}

impl Verdict {
    fn name(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::Missing => "MISSING",
            Self::Unverified => "UNVERIFIED",
        }
    }
}

pub fn verdict(
    events: &[String],
    receipt: Option<&Receipt>,
    claimed_at: Option<DateTime<Utc>>,
    archived: &Archived,
) -> (Verdict, String) {
    use Verdict::{Missing, Ok, Unverified};
    let Some(claimed_at) = claimed_at else {
        return (Missing, "no processed_batches claim".into());
    };
    if let Some(id) = events.iter().find(|id| !archived.contains(id.as_bytes())) {
        return (Missing, format!("event {id} not in Parquet"));
    }
    let Some(receipt) = receipt else {
        return (Unverified, "no replay receipt".into());
    };
    let accepted = receipt.accepted.filter(|_| !receipt.duplicate);
    match accepted {
        None => (
            Unverified,
            "duplicate receipt: accepted count unknown".into(),
        ),
        Some(accepted) if accepted != events.len() as i64 => (
            Unverified,
            format!("partial accept: {accepted} of {} events", events.len()),
        ),
        _ if claimed_at.timestamp_millis() < receipt.posted_at_ms => (
            Unverified,
            "claim predates the replay: may be an earlier partial accept".into(),
        ),
        _ => (Ok, String::new()),
    }
}

fn parquet_files(directory: &Path, found: &mut Vec<PathBuf>) -> Result<()> {
    let entries = std::fs::read_dir(directory)
        .with_context(|| format!("read directory {}", directory.display()))?;
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            parquet_files(&path, found)?;
        } else if path.extension().is_some_and(|suffix| suffix == "parquet") {
            found.push(path);
        }
    }
    Ok(())
}

fn event_ids(path: &Path) -> Result<Vec<Box<[u8]>>> {
    let reader = SerializedFileReader::new(File::open(path)?)?;
    let schema = reader.metadata().file_metadata().schema_descr_ptr();
    let column = schema
        .columns()
        .iter()
        .position(|column| column.path().string() == "event_id")
        .context("event_id column is missing")?;
    let mut ids = Vec::new();
    for index in 0..reader.num_row_groups() {
        let group = reader.get_row_group(index)?;
        let ColumnReader::ByteArrayColumnReader(mut values) = group.get_column_reader(column)?
        else {
            anyhow::bail!("event_id column is not a string");
        };
        let (mut levels, mut page) = (Vec::new(), Vec::new());
        loop {
            levels.clear();
            page.clear();
            let (rows, ..) = values.read_records(ROWS, Some(&mut levels), None, &mut page)?;
            if rows == 0 {
                break;
            }
            ids.extend(page.iter().map(|id| Box::from(id.data())));
        }
    }
    Ok(ids)
}

pub async fn archived_events(directory: &Path) -> Result<Archived> {
    let mut files = Vec::new();
    parquet_files(directory, &mut files)?;
    let read = |path: PathBuf| async move {
        let read = tokio::task::spawn_blocking(move || {
            event_ids(&path).with_context(|| path.display().to_string())
        });
        read.await?
    };
    let reads = futures::stream::iter(files.into_iter().map(read)).buffer_unordered(FILES);
    reads
        .try_fold(Archived::new(), |mut all, ids| async move {
            all.extend(ids);
            Ok(all)
        })
        .await
}

pub struct Evidence<'a> {
    pub stream: &'a Stream,
    pub receipts: Option<&'a Store>,
    pub pool: &'a Pool,
    pub consumer: &'a str,
    pub archived: &'a Archived,
}

impl Evidence<'_> {
    async fn receipt(&self, seq: u64) -> Result<Option<Receipt>> {
        let Some(store) = self.receipts else {
            return Ok(None);
        };
        let Some(value) = store.get(seq.to_string()).await? else {
            return Ok(None);
        };
        let receipt = serde_json::from_slice(&value);
        receipt.with_context(|| format!("receipt {seq}")).map(Some)
    }

    async fn claimed_at(&self, batch_id: &str) -> Result<Option<DateTime<Utc>>> {
        let client = self.pool.get().await?;
        let sql = "SELECT processed_at FROM jammy.processed_batches WHERE consumer = $1 AND batch_id = $2";
        let statement = client.prepare_cached(sql).await?;
        let row = client
            .query_opt(&statement, &[&self.consumer, &batch_id])
            .await?;
        Ok(row.map(|row| row.try_get(0)).transpose()?)
    }

    async fn judge(&self, seq: u64) -> Result<Option<(Verdict, String)>> {
        let message = match self.stream.get_raw_message(seq).await {
            Ok(message) => message,
            Err(error) if matches!(error.kind(), RawMessageErrorKind::NoMessageFound) => {
                return Ok(None);
            }
            Err(error) => return Err(error).with_context(|| format!("stream seq {seq}")),
        };
        let header = |name| nats_header(&message.headers, name).unwrap_or_default();
        let batch_id = header("Nats-Msg-Id");
        let (batch, _) = decode_batch(
            message.payload.clone(),
            header("Content-Type"),
            header("Content-Encoding"),
            MAX_DECODED,
            MAX_DECODED,
        )
        .with_context(|| format!("stream seq {seq}"))?;
        let events: Vec<_> = batch
            .events
            .into_iter()
            .map(|event| event.event_id)
            .collect();
        let (receipt, claimed_at) = tokio::try_join!(self.receipt(seq), self.claimed_at(batch_id))?;
        let (verdict, reason) = verdict(&events, receipt.as_ref(), claimed_at, self.archived);
        let (count, name) = (events.len(), verdict.name());
        let line = format!("{seq}\t{batch_id}\t{count}\t{name}\t{reason}");
        Ok(Some((verdict, line)))
    }

    pub async fn report(&self, out: &mut impl Write) -> Result<usize> {
        let state = self.stream.get_info().await?.state;
        let last = if state.messages > 0 {
            state.last_sequence
        } else {
            0
        };
        let judged = futures::stream::iter(state.first_sequence..=last)
            .map(|seq| self.judge(seq))
            .buffered(BATCHES);
        let (mut judged, mut counts) = (pin!(judged), HashMap::new());
        while let Some(result) = judged.try_next().await? {
            if let Some((verdict, line)) = result {
                *counts.entry(verdict).or_insert(0) += 1;
                writeln!(out, "{line}")?;
            }
        }
        let count = |verdict| counts.get(&verdict).copied().unwrap_or(0);
        let (missing, unverified) = (count(Verdict::Missing), count(Verdict::Unverified));
        writeln!(
            out,
            "# total OK={} MISSING={missing} UNVERIFIED={unverified}",
            count(Verdict::Ok)
        )?;
        Ok(missing + unverified)
    }
}

pub async fn run(arguments: impl IntoIterator<Item = String>) -> Result<usize> {
    let (mut flags, _) = flags::parse(arguments, &["parquet-dir", "consumer"])?;
    let directory = flags.remove("parquet-dir").unwrap_or_default();
    ensure!(!directory.is_empty(), "-parquet-dir is required");
    let consumer = flags
        .remove("consumer")
        .unwrap_or_else(|| "processor".to_owned());
    let (name, bucket) = settings::store()?;
    let archived = archived_events(Path::new(&directory)).await?;
    let jetstream = async_nats::jetstream::new(natsx::connect().await?);
    let stream = jetstream.get_stream(&name).await?;
    let receipts = store::receipts(&jetstream, &bucket).await?;
    let pool = dbx::open()?;
    let evidence = Evidence {
        stream: &stream,
        receipts: receipts.as_ref(),
        pool: &pool,
        consumer: &consumer,
        archived: &archived,
    };
    evidence.report(&mut std::io::stdout().lock()).await
}

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use futures::{StreamExt, stream};
use jammy_common::delivery::{Delivery, Replies, Verdict};
use jammy_common::{codec, gate};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::archive::Archive;
use crate::file::Row;
use crate::index::{Index, Progress, hour_prefix, object_bounds};
use crate::manifest::{Manifest, Ref, manifest_key, put_json};
use crate::pull::{Flusher, Held};

const DECODE_LIMIT: usize = 64 << 20;
const DECODE_TASKS: usize = 4;
const WRITES_PER_FLUSH: usize = 4;
const STALE_INTERVAL: Duration = Duration::from_secs(120);
const STALE_GRACE: TimeDelta = TimeDelta::minutes(1);

struct Decoded {
    stream: String,
    ingest: String,
    sequence: u64,
    received: DateTime<Utc>,
    rows: Vec<Row>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Group {
    prefix: String,
    ingest: String,
    stream: String,
    version: i32,
}

type Items = Vec<(u64, Vec<Row>)>;

struct Job {
    object: String,
    ingest: String,
    stream: String,
    items: Items,
}

#[derive(Default)]
struct State {
    index: Option<Index>,
    received: HashMap<String, DateTime<Utc>>,
    progress: HashMap<String, DateTime<Utc>>,
    settled: Option<HashMap<String, DateTime<Utc>>>,
    since: Option<DateTime<Utc>>,
    next_stale: Option<Instant>,
}

pub struct Archiver {
    archive: Archive,
    replies: Arc<dyn Replies>,
    lateness: TimeDelta,
    key_prefix: String,
    owners: StdMutex<HashMap<String, Arc<Mutex<()>>>>,
    state: Mutex<State>,
}

fn decode(delivery: &Delivery) -> Result<Decoded> {
    let position = delivery
        .position
        .as_ref()
        .ok_or_else(|| anyhow!("message has no JetStream metadata"))?;
    let ingest = delivery.header("Jammy-Ingest-Id");
    let received = delivery.header("Jammy-Received-At-Ms").parse::<i64>();
    let (Ok(received_at), false) = (received, ingest.is_empty()) else {
        bail!("missing archive routing headers");
    };
    let received = DateTime::from_timestamp_millis(received_at)
        .ok_or_else(|| anyhow!("archive receive time out of range"))?;
    let (batch, _) = codec::decode_batch(
        delivery.payload.clone(),
        delivery.header("Content-Type"),
        delivery.header("Content-Encoding"),
        DECODE_LIMIT,
        DECODE_LIMIT,
    )?;
    ensure!(
        batch.batch_id == delivery.header("Nats-Msg-Id"),
        "Nats-Msg-Id does not match batch_id"
    );
    let ingest_id = Bytes::copy_from_slice(ingest.as_bytes());
    let mut rows = Vec::with_capacity(batch.events.len());
    for event in batch.events {
        rows.push(Row {
            primary_value: gate::project_primary_value(&event)?,
            event_id: event.event_id.into(),
            routing_key: event.routing_key.into(),
            profile: event.profile.into(),
            schema_version: event.schema_version as i32,
            event_time: event.event_time_unix_ms,
            received_at,
            ingest_id: ingest_id.clone(),
            payload: event.payload,
        });
    }
    Ok(Decoded {
        stream: position.stream.clone(),
        ingest: ingest.to_owned(),
        sequence: position.sequence,
        received,
        rows,
    })
}

async fn decode_all(deliveries: Vec<Delivery>) -> Result<Vec<Result<Decoded>>> {
    let size = deliveries.len().div_ceil(DECODE_TASKS).max(1);
    let mut rest = deliveries.into_iter();
    let mut tasks = Vec::new();
    loop {
        let part: Vec<_> = rest.by_ref().take(size).collect();
        if part.is_empty() {
            break;
        }
        tasks.push(tokio::task::spawn_blocking(move || {
            part.iter().map(decode).collect::<Vec<_>>()
        }));
    }
    let mut decoded = Vec::new();
    for task in tasks {
        decoded.extend(task.await?);
    }
    Ok(decoded)
}

fn rows_in(items: &Items) -> usize {
    items.iter().map(|(_, rows)| rows.len()).sum()
}

fn plan(
    group: &Group,
    prefix: &str,
    items: Items,
    taken: &mut HashSet<String>,
    known: &dyn Fn(&str) -> bool,
    jobs: &mut Vec<Job>,
) -> Result<()> {
    let (Some(first), Some(last)) = (items.first(), items.last()) else {
        return Ok(());
    };
    let (first, last) = (first.0, last.0);
    let object = format!("{prefix}{}-{first}-{last}.parquet", group.ingest);
    if known(&object) || taken.contains(&object) {
        if first == last {
            bail!("cannot verify coverage for existing archive object {object}");
        }
        let middle = rows_in(&items) / 2;
        let mut seen = 0;
        let at = items
            .iter()
            .position(|(_, rows)| {
                seen += rows.len();
                seen > middle
            })
            .unwrap_or(1)
            .max(1);
        let mut left = items;
        let right = left.split_off(at);
        plan(group, prefix, left, taken, known, jobs)?;
        return plan(group, prefix, right, taken, known, jobs);
    }
    taken.insert(object.clone());
    jobs.push(Job {
        object,
        ingest: group.ingest.clone(),
        stream: group.stream.clone(),
        items,
    });
    Ok(())
}

fn ranges(items: &Items) -> Vec<[u64; 2]> {
    let mut ranges: Vec<[u64; 2]> = Vec::new();
    for (sequence, _) in items {
        match ranges.last_mut() {
            Some(range) if sequence - range[1] <= 1 => range[1] = *sequence,
            _ => ranges.push([*sequence; 2]),
        }
    }
    ranges
}

fn newest(times: &mut HashMap<String, DateTime<Utc>>, key: &str, time: DateTime<Utc>) {
    match times.get_mut(key) {
        Some(known) => *known = time.max(*known),
        None => {
            times.insert(key.to_owned(), time);
        }
    }
}

impl Archiver {
    pub fn new(
        archive: Archive,
        replies: Arc<dyn Replies>,
        lateness: TimeDelta,
        key_prefix: &str,
    ) -> Self {
        Self {
            archive,
            replies,
            lateness,
            key_prefix: key_prefix.to_owned(),
            owners: StdMutex::default(),
            state: Mutex::default(),
        }
    }

    fn owner(&self, name: &str) -> Arc<Mutex<()>> {
        let mut owners = self.owners.lock().expect("owner lock table");
        owners.entry(name.to_owned()).or_default().clone()
    }

    async fn recover(
        &self,
        index: &mut Index,
        prefix: &str,
        object: &str,
    ) -> Result<Option<Manifest>> {
        let Some((ingest, first, last)) = object_bounds(object, prefix) else {
            return Ok(None);
        };
        let Some(mut manifest) = self.archive.inspect(object).await? else {
            return Ok(None);
        };
        if manifest.stream.is_none() || manifest.sequence_ranges.is_empty() {
            return Ok(None);
        }
        (manifest.first_seq, manifest.last_seq) = (Some(first), Some(last));
        if let Some(secondary) = &self.archive.secondary {
            secondary
                .enqueue_recovered(object, &manifest.sha256)
                .await?;
        }
        put_json(&*self.archive.objects, &manifest_key(object), &manifest).await?;
        let reference = Ref {
            key: object.to_owned(),
            rows: manifest.rows,
            sha256: manifest.sha256.clone(),
        };
        index.record(reference, manifest.clone(), ingest)?;
        Ok(Some(manifest))
    }

    async fn load(&self) -> Result<Index> {
        let mut index = Index::load(
            self.archive.objects.clone(),
            &self.key_prefix,
            self.archive.instruments.clone(),
            Box::new(|manifest| manifest.source == "jetstream"),
        )
        .await?;
        for prefix in index.orphan_prefixes() {
            for object in index.orphans(&prefix) {
                self.recover(&mut index, &prefix, &object).await?;
            }
        }
        Ok(index)
    }

    async fn covered(&self, index: &mut Index, group: &Group, sequence: u64) -> Result<bool> {
        let covers = |manifest: &Manifest| {
            manifest.stream.as_ref() == Some(&group.stream)
                && manifest.schema_version == group.version
                && manifest.covers(sequence)
        };
        let owned = |object: &str, prefix: &str| {
            object_bounds(object, prefix)
                .filter(|(ingest, _, _)| *ingest == group.ingest)
                .map(|(_, first, last)| first..=last)
        };
        for prefix in [group.prefix.clone(), index.late(&group.prefix)] {
            if index
                .manifests(&prefix)
                .any(|(object, manifest)| covers(manifest) && owned(object, &prefix).is_some())
            {
                return Ok(true);
            }
            for object in index.orphans(&prefix) {
                let inside =
                    owned(&object, &prefix).is_some_and(|bounds| bounds.contains(&sequence));
                if inside
                    && let Some(manifest) = self.recover(index, &prefix, &object).await?
                    && covers(&manifest)
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    async fn plan(&self, index: &mut Index, groups: BTreeMap<Group, Items>) -> Result<Vec<Job>> {
        let (mut jobs, mut taken) = (Vec::new(), HashSet::new());
        for (group, items) in groups {
            index.warm(&group.prefix, &group.ingest).await?;
            let mut missing = Vec::with_capacity(items.len());
            for (sequence, rows) in items {
                if !self.covered(index, &group, sequence).await? {
                    missing.push((sequence, rows));
                }
            }
            let prefix = index.target_prefix(&group.prefix, &group.ingest);
            let known = |object: &str| index.known(&prefix, object);
            plan(&group, &prefix, missing, &mut taken, &known, &mut jobs)?;
        }
        Ok(jobs)
    }

    async fn write(&self, job: Job) -> Result<(Ref, Manifest, String)> {
        let manifest = Manifest {
            source: "jetstream".to_owned(),
            stream: Some(job.stream),
            first_seq: job.items.first().map(|item| item.0),
            last_seq: job.items.last().map(|item| item.0),
            sequence_ranges: ranges(&job.items),
            ..Manifest::default()
        };
        let rows = job.items.into_iter().flat_map(|(_, rows)| rows).map(Ok);
        let (reference, manifest) = self.archive.write(&job.object, rows, manifest).await?;
        Ok((reference, manifest, job.ingest))
    }

    async fn persist(&self, deliveries: Vec<Decoded>) -> Result<()> {
        let owners: BTreeSet<String> = deliveries
            .iter()
            .map(|delivery| delivery.ingest.clone())
            .collect();
        let mut claims = Vec::with_capacity(owners.len());
        for owner in &owners {
            claims.push(self.owner(owner).lock_owned().await);
        }
        let (mut received, mut progress) = (HashMap::new(), HashMap::new());
        let mut groups: BTreeMap<Group, Items> = BTreeMap::new();
        for delivery in deliveries {
            newest(&mut received, &delivery.ingest, delivery.received);
            newest(&mut progress, &delivery.stream, delivery.received);
            for row in delivery.rows {
                let profile = std::str::from_utf8(&row.profile)?;
                let time = DateTime::from_timestamp_millis(row.event_time)
                    .ok_or_else(|| anyhow!("event time out of range"))?;
                let group = Group {
                    prefix: hour_prefix(&self.key_prefix, profile, time),
                    ingest: delivery.ingest.clone(),
                    stream: delivery.stream.clone(),
                    version: row.schema_version,
                };
                let items = groups.entry(group).or_default();
                match items.last_mut() {
                    Some((sequence, rows)) if *sequence == delivery.sequence => rows.push(row),
                    _ => items.push((delivery.sequence, vec![row])),
                }
            }
        }
        let jobs = {
            let mut state = self.state.lock().await;
            if state.index.is_none() {
                state.index = Some(self.load().await?);
            }
            let index = state.index.as_mut().expect("index is loaded");
            self.plan(index, groups).await?
        };
        let written: Vec<_> = stream::iter(jobs)
            .map(|job| self.write(job))
            .buffer_unordered(WRITES_PER_FLUSH)
            .collect()
            .await;
        let mut state = self.state.lock().await;
        let index = state.index.as_mut().expect("index is loaded");
        let mut failed = None;
        for result in written {
            match result {
                Ok((reference, manifest, ingest)) => index.record(reference, manifest, &ingest)?,
                Err(error) => {
                    failed.get_or_insert(error);
                }
            }
        }
        if let Some(error) = failed {
            return Err(error);
        }
        for owner in &owners {
            index.flush(owner, None, self.lateness).await?;
        }
        self.seal_stale(&mut state, received, progress, &owners)
            .await;
        Ok(())
    }

    async fn seal_stale(
        &self,
        state: &mut State,
        received: HashMap<String, DateTime<Utc>>,
        progress: HashMap<String, DateTime<Utc>>,
        held: &BTreeSet<String>,
    ) {
        for (owner, time) in received {
            newest(&mut state.received, &owner, time);
        }
        for (stream, time) in progress {
            newest(&mut state.progress, &stream, time);
        }
        let now = Instant::now();
        if state.next_stale.is_some_and(|next| now < next) {
            return;
        }
        if state.since.is_none() && state.settled.is_some() {
            state.since = state.progress.values().max().copied();
        }
        let claim = |owner: &str| -> Option<Option<OwnedMutexGuard<()>>> {
            if held.contains(owner) {
                return Some(None);
            }
            self.owner(owner).try_lock_owned().ok().map(Some)
        };
        let progress = Progress {
            settled: state.settled.as_ref(),
            received: &state.received,
            since: state.since,
            lateness: self.lateness,
            grace: STALE_GRACE,
        };
        let index = state.index.as_mut().expect("index is loaded");
        if let Err(error) = index.seal_stale(&progress, claim).await {
            tracing::warn!(error = format!("{error:#}"), "Stale owner seal failed");
        }
        state.settled = Some(state.progress.clone());
        state.next_stale = Some(now + STALE_INTERVAL);
    }

    fn report(&self, stream: &str, messages: &[(u64, usize)]) {
        let rows: usize = messages.iter().map(|(_, rows)| rows).sum();
        let instruments = &self.archive.instruments;
        instruments
            .messages
            .with_label_values(&[stream])
            .inc_by(messages.len() as u64);
        instruments
            .rows
            .with_label_values(&[stream])
            .inc_by(rows as u64);
        tracing::debug!(
            stream,
            messages = messages.len(),
            rows,
            first_seq = messages.first().map(|message| message.0),
            last_seq = messages.last().map(|message| message.0),
            "Archive batch committed"
        );
    }

    async fn reject(&self, message: &Held, error: &anyhow::Error) -> Result<()> {
        message
            .settle(&*self.replies, Verdict::Terminate(""))
            .await
            .map_err(|failed| anyhow!("{error:#}; terminate failed: {failed:#}"))?;
        let position = message.delivery.position.as_ref();
        tracing::warn!(
            stream = position.map(|position| position.stream.as_str()),
            stream_seq = position.map(|position| position.sequence),
            error = format!("{error:#}"),
            "JetStream archive message terminated as invalid"
        );
        self.archive.instruments.file("poison");
        Ok(())
    }
}

#[async_trait]
impl Flusher for Archiver {
    async fn flush(&self, messages: &[Held]) -> Result<()> {
        let live: Vec<_> = messages
            .iter()
            .filter(|message| !message.settled())
            .collect();
        let deliveries = live
            .iter()
            .map(|message| message.delivery.clone())
            .collect();
        let mut valid: BTreeMap<(String, u64), (&Held, Decoded)> = BTreeMap::new();
        let mut invalid = None;
        for (message, decoded) in live.into_iter().zip(decode_all(deliveries).await?) {
            match decoded {
                Ok(decoded) => {
                    valid
                        .entry((decoded.stream.clone(), decoded.sequence))
                        .or_insert((message, decoded));
                }
                Err(error) => {
                    if let Err(error) = self.reject(message, &error).await {
                        invalid = Some(error);
                    }
                }
            }
        }
        if let Some(error) = invalid {
            return Err(error);
        }
        if valid.is_empty() {
            return Ok(());
        }
        let mut committed: BTreeMap<String, Vec<(u64, usize)>> = BTreeMap::new();
        let (mut accepted, mut deliveries) = (Vec::new(), Vec::new());
        for ((stream, sequence), (message, decoded)) in valid {
            committed
                .entry(stream)
                .or_default()
                .push((sequence, decoded.rows.len()));
            accepted.push(message);
            deliveries.push(decoded);
        }
        self.persist(deliveries).await?;
        for message in accepted {
            if let Err(error) = message.settle(&*self.replies, Verdict::Ack).await {
                let position = message.delivery.position.as_ref();
                tracing::warn!(
                    stream = position.map(|position| position.stream.as_str()),
                    stream_seq = position.map(|position| position.sequence),
                    error = %error,
                    "JetStream archive ack failed"
                );
            }
        }
        for (stream, messages) in &committed {
            self.report(stream, messages);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "sourcejs_tests.rs"]
mod tests;

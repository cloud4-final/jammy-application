use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Mutex;

use anyhow::{Result, anyhow};
use async_nats::HeaderMap;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use jammy_common::delivery::{Delivery, Position, Replies, Verdict};
use jammy_common::obs::Metrics;
use jammy_common::pb;
use jammy_s3::{Objects, Reader, S3Error, Source};
use prost::Message;

use crate::instruments::Instruments;

type Failure = Box<dyn Fn(&str) -> Option<anyhow::Error> + Send + Sync>;

#[derive(Default)]
pub struct Memory {
    pub data: Mutex<BTreeMap<String, Bytes>>,
    pub puts: Mutex<HashMap<String, usize>>,
    pub fail: Mutex<Option<Failure>>,
}

impl Memory {
    pub fn fail_with(&self, fail: impl Fn(&str) -> Option<anyhow::Error> + Send + Sync + 'static) {
        *self.fail.lock().unwrap() = Some(Box::new(fail));
    }

    pub fn set(&self, key: &str, data: impl Into<Bytes>) {
        self.data
            .lock()
            .unwrap()
            .insert(key.to_owned(), data.into());
    }

    pub fn remove(&self, key: &str) {
        self.data.lock().unwrap().remove(key).unwrap();
    }

    pub fn read(&self, key: &str) -> Option<Bytes> {
        self.data.lock().unwrap().get(key).cloned()
    }

    pub fn puts(&self, key: &str) -> usize {
        self.puts
            .lock()
            .unwrap()
            .get(key)
            .copied()
            .unwrap_or_default()
    }

    pub fn written(&self, prefix: &str) -> Vec<String> {
        let mut keys: Vec<_> = self
            .puts
            .lock()
            .unwrap()
            .keys()
            .filter(|key| key.starts_with(prefix))
            .cloned()
            .collect();
        keys.sort();
        keys
    }
}

#[async_trait]
impl Objects for Memory {
    async fn put(&self, key: &str, source: Source, size: u64, _: &str) -> Result<()> {
        tokio::task::yield_now().await;
        if let Some(error) = self
            .fail
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|fail| fail(key))
        {
            return Err(error);
        }
        let data = match source {
            Source::Bytes(data) => data,
            Source::File(path) => std::fs::read(path)?.into(),
        };
        assert_eq!(data.len() as u64, size);
        self.set(key, data);
        *self.puts.lock().unwrap().entry(key.to_owned()).or_default() += 1;
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<Reader> {
        let data = self.read(key).ok_or_else(|| S3Error {
            status: Some(404),
            code: Some("NoSuchKey".into()),
            io: false,
            detail: format!("missing {key}"),
        })?;
        Ok(Box::pin(std::io::Cursor::new(data)))
    }

    async fn exists(&self, key: &str) -> Result<bool> {
        Ok(self.read(key).is_some())
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let data = self.data.lock().unwrap();
        Ok(data
            .keys()
            .filter(|key| key.starts_with(prefix))
            .cloned()
            .collect())
    }

    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<bool> {
        if self.read(key).is_some() {
            return Ok(false);
        }
        self.set(key, data);
        Ok(true)
    }
}

#[derive(Default)]
pub struct Recorded(pub Mutex<Vec<(u64, Verdict)>>);

impl Recorded {
    pub fn verdicts(&self) -> Vec<(u64, Verdict)> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, verdict)| *verdict != Verdict::Progress)
            .copied()
            .collect()
    }
}

#[async_trait]
impl Replies for Recorded {
    async fn reply(&self, delivery: &Delivery, verdict: Verdict) -> Result<()> {
        let position = delivery
            .position
            .as_ref()
            .ok_or_else(|| anyhow!("no position"))?;
        self.0.lock().unwrap().push((position.sequence, verdict));
        Ok(())
    }
}

pub fn instruments() -> Instruments {
    Instruments::new(&Metrics::new("archiver", "test", "test").unwrap(), &[]).unwrap()
}

pub fn directory() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

pub fn is_empty(path: &Path) -> bool {
    std::fs::read_dir(path).unwrap().next().is_none()
}

pub fn delivery(
    stream: &str,
    ingest: &str,
    sequence: u64,
    received: DateTime<Utc>,
    events: &[DateTime<Utc>],
) -> Delivery {
    let id = format!("batch-{sequence}");
    let events = events
        .iter()
        .enumerate()
        .map(|(index, time)| pb::Event {
            event_id: format!("{id}-{index}"),
            routing_key: "asset".into(),
            profile: "synth-small".into(),
            schema_version: 1,
            event_time_unix_ms: time.timestamp_millis(),
            ..Default::default()
        })
        .collect();
    let batch = pb::EventBatch {
        batch_id: id.clone(),
        events,
        ..Default::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert("Nats-Msg-Id", id);
    headers.insert("Content-Type", "application/x-protobuf");
    headers.insert("Jammy-Ingest-Id", ingest);
    headers.insert(
        "Jammy-Received-At-Ms",
        received.timestamp_millis().to_string(),
    );
    Delivery {
        payload: batch.encode_to_vec().into(),
        headers,
        position: Some(Position {
            stream: stream.to_owned(),
            sequence,
            delivered: 1,
        }),
        reply: None,
    }
}

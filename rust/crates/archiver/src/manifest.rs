use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, NaiveDateTime, Utc};
use jammy_common::problem::go_json;
use jammy_s3::{JSON, Objects, Source, read_all};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Ref {
    pub key: String,
    pub rows: i64,
    pub sha256: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Manifest {
    #[serde(rename = "manifest_version")]
    pub version: i64,
    pub rows: i64,
    pub sha256: String,
    pub min_event_time: String,
    pub max_event_time: String,
    pub source: String,
    pub stream: Option<String>,
    pub first_seq: Option<u64>,
    pub last_seq: Option<u64>,
    pub partition_name: Option<String>,
    pub schema_version: i32,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sequence_ranges: Vec<[u64; 2]>,
}

impl Manifest {
    pub fn covers(&self, sequence: u64) -> bool {
        let (Some(first), Some(last)) = (self.first_seq, self.last_seq) else {
            return false;
        };
        if sequence < first || sequence > last {
            return false;
        }
        if self.sequence_ranges.is_empty() {
            return first == last;
        }
        let after = self
            .sequence_ranges
            .partition_point(|range| range[1] < sequence);
        self.sequence_ranges
            .get(after)
            .is_some_and(|range| range[0] <= sequence)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("existing archive manifest differs for {0}")]
pub struct Conflict(pub String);

const STAMP: &str = "%Y-%m-%dT%H:%M:%S%.3fZ";

pub fn stamp(time: DateTime<Utc>) -> String {
    time.format(STAMP).to_string()
}

pub fn parse_stamp(value: &str) -> Result<DateTime<Utc>> {
    let time = NaiveDateTime::parse_from_str(value, STAMP)
        .with_context(|| format!("invalid archive time {value:?}"))?;
    Ok(time.and_utc())
}

pub fn manifest_key(key: &str) -> String {
    format!(
        "{}.manifest.json",
        key.strip_suffix(".parquet").unwrap_or(key)
    )
}

pub fn digest(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

pub async fn put_json<T: Serialize>(store: &dyn Objects, key: &str, value: &T) -> Result<String> {
    let data = go_json(value).into_bytes();
    let hash = digest(&data);
    let size = data.len() as u64;
    store
        .put(key, Source::Bytes(data.into()), size, JSON)
        .await
        .with_context(|| format!("upload archive {key}"))?;
    Ok(hash)
}

pub async fn put_json_once<T: Serialize + DeserializeOwned>(
    store: &dyn Objects,
    key: &str,
    value: &mut T,
    matches: impl Fn(&T, &T) -> bool,
) -> Result<String> {
    let exists = store
        .exists(key)
        .await
        .with_context(|| format!("check archive {key}"))?;
    if !exists {
        return put_json(store, key, value).await;
    }
    let stored = read_all(store, key)
        .await
        .with_context(|| format!("read existing archive {key}"))?;
    if stored != go_json(value).as_bytes() {
        match serde_json::from_slice(&stored) {
            Ok(existing) if matches(&existing, value) => *value = existing,
            _ => return Err(anyhow!(Conflict(key.to_owned()))),
        }
    }
    Ok(digest(&stored))
}

pub async fn read_json<T: DeserializeOwned>(store: &dyn Objects, key: &str) -> Result<T> {
    Ok(serde_json::from_slice(&read_all(store, key).await?)?)
}

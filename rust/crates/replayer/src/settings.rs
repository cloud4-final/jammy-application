use std::collections::HashMap;
use std::fs::File;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use jammy_common::config::{Common, lookup, parse_list};
use jammy_common::hmacauth::REPLAY_KEY_ID;
use url::Url;

use crate::selection::{self, Selected};

const RECEIPTS: &str = "replay-receipts";

pub struct Plan {
    pub epoch: i64,
    pub batches: Vec<Selected>,
    pub domain: String,
}

pub struct Settings {
    pub common: Common,
    pub stream: String,
    pub bucket: String,
    pub consumer: String,
    pub holder: String,
    pub table: String,
    pub key: (String, String),
    pub dynamo_endpoint: String,
    pub targets: Vec<String>,
    pub selection: Option<Plan>,
    pub interval: Duration,
    pub secret: Vec<u8>,
}

fn needed(name: &str, fallback: &str) -> Result<String> {
    let value = lookup(name, fallback)?;
    ensure!(!value.is_empty(), "{name} is required");
    Ok(value)
}

pub fn store() -> Result<(String, String)> {
    Ok((
        needed("REPLAY_STREAM", "raw-b")?,
        needed("REPLAY_RECEIPTS_BUCKET", RECEIPTS)?,
    ))
}

fn target(raw: &str) -> Result<String> {
    let trimmed = raw.trim_end_matches('/');
    let origin = Url::parse(trimmed).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.has_host()
            && url.path() == "/"
            && !trimmed.contains(['?', '#', '@'])
    });
    ensure!(
        origin,
        "invalid REPLAY_TARGETS: expected http(s)://host[:port] without a path"
    );
    Ok(trimmed.to_owned())
}

fn plan(targets: usize, stream: &str, bucket: &str) -> Result<Option<Plan>> {
    let Some(path) = std::env::var_os("REPLAY_SELECTION_FILE") else {
        return Ok(None);
    };
    let variable = |name: &str| std::env::var(name).unwrap_or_default();
    let epoch = variable("REPLAY_EXPECTED_EPOCH").parse().unwrap_or(0);
    if epoch < 1 || targets != 1 || bucket == RECEIPTS {
        bail!(
            "selected replay requires a positive REPLAY_EXPECTED_EPOCH, one target and a dedicated receipt bucket"
        );
    }
    let file = File::open(path).context("read REPLAY_SELECTION_FILE")?;
    let batches = selection::read(file, stream).context("read replay selection")?;
    Ok(Some(Plan {
        epoch,
        batches,
        domain: variable("REPLAY_JETSTREAM_DOMAIN"),
    }))
}

fn secret(path: &str) -> Result<Vec<u8>> {
    let keys = std::fs::read(path)
        .ok()
        .and_then(|data| serde_json::from_slice::<HashMap<String, String>>(&data).ok());
    keys.and_then(|mut keys| keys.remove(REPLAY_KEY_ID))
        .filter(|key| !key.is_empty())
        .map(String::into_bytes)
        .ok_or_else(|| anyhow!("invalid REPLAY_KEYS_FILE: expected {{\"replay\": \"<secret>\"}}"))
}

impl Settings {
    pub fn load() -> Result<Self> {
        let common = Common::load()?;
        let (stream, bucket) = store()?;
        let consumer = needed("REPLAY_CONSUMER", "replayer")?;
        let holder = needed("REPLAY_LEASE_HOLDER", "")?;
        let table = needed("LEASE_TABLE", "")?;
        let key = (
            needed("LEASE_KEY_NAME", "lease_id")?,
            needed("LEASE_KEY_VALUE", "db-primary")?,
        );
        let dynamo_endpoint = lookup("DYNAMODB_ENDPOINT", "")?;
        let targets = parse_list(&needed("REPLAY_TARGETS", "")?)
            .map_err(|error| anyhow!("invalid REPLAY_TARGETS: {error}"))?;
        let targets: Vec<_> = targets
            .iter()
            .map(|raw| target(raw))
            .collect::<Result<_>>()?;
        let selection = plan(targets.len(), &stream, &bucket)?;
        let rate = needed("REPLAY_RATE_PER_SECOND", "5")?.parse().unwrap_or(0);
        ensure!(rate > 0u16, "invalid REPLAY_RATE_PER_SECOND");
        let secret = secret(&needed("REPLAY_KEYS_FILE", "")?)?;
        Ok(Self {
            common,
            stream,
            bucket,
            consumer,
            holder,
            table,
            key,
            dynamo_endpoint,
            targets,
            selection,
            interval: Duration::from_secs(1) / u32::from(rate),
            secret,
        })
    }

    pub fn log(&self) {
        tracing::info!(
            stream = self.stream,
            consumer = self.consumer,
            targets = self.targets.len(),
            rate_per_second = (1.0 / self.interval.as_secs_f64()).round() as u64,
            lease_holder = self.holder,
            "replayer started"
        );
    }
}

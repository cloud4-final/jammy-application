use std::time::Duration;

use anyhow::{Result, bail};
use async_nats::jetstream::stream::{DiscardPolicy, RetentionPolicy};
use jammy_common::config::{
    Common, boolean, duration, int_range, lookup, positive_duration, positive_size,
};
use jammy_common::hmacauth::{Auth, replay_headers};
use jammy_common::leasefence::Fence;
use jammy_common::{dbx, gate, natsx};

use crate::server;
use crate::sinkjs::Options;

pub struct Settings {
    pub common: Common,
    pub intake: server::Config,
    pub backend: BackendSettings,
}

pub enum BackendSettings {
    JetStream {
        options: Options,
        lease_grace: Option<Duration>,
        flex_lease_max_age: Option<Duration>,
    },
    Database {
        fence: Option<Fence>,
    },
}

fn replicas(name: &str, fallback: &str) -> Result<usize> {
    match int_range(name, fallback, 1, 5) {
        Ok(count) => Ok(count as usize),
        Err(_) => bail!("invalid {name}"),
    }
}

fn lease_gate() -> Result<Option<Duration>> {
    if !boolean("INGEST_LEASE_GATE", "false")? {
        return Ok(None);
    }
    dbx::Settings::load()?;
    match duration("INGEST_LEASE_GATE_SECONDS", "165") {
        Ok(grace) if !grace.is_zero() => Ok(Some(grace)),
        _ => bail!("INGEST_LEASE_GATE_SECONDS must be a positive integer"),
    }
}

fn flex_lease_max_age(pipeline: &str) -> Result<Option<Duration>> {
    if !boolean("INGEST_FLEX_ACTIVE_LEASE", "false")? {
        return Ok(None);
    }
    if pipeline != "jetstream" {
        bail!("INGEST_FLEX_ACTIVE_LEASE requires the JetStream ingest backend");
    }
    dbx::Settings::load()?;
    let max_age = duration("LEASE_FENCE_SECONDS", "10")?;
    let ttl = duration("LEASE_TTL_SECONDS", "15")?;
    if max_age.is_zero() || max_age >= ttl {
        bail!("LEASE_FENCE_SECONDS must be positive and less than LEASE_TTL_SECONDS");
    }
    Ok(Some(max_age))
}

impl Settings {
    pub fn load() -> Result<Self> {
        let common = Common::load()?;
        let inflight = match lookup("INGEST_MAX_INFLIGHT", "64")?.parse::<u32>() {
            Ok(count) if count > 0 && count <= i32::MAX as u32 => count as usize,
            _ => bail!("invalid INGEST_MAX_INFLIGHT"),
        };
        let replay_keys = lookup("INGEST_REPLAY_KEYS_FILE", "")?;
        let replay = if replay_keys.is_empty() {
            None
        } else {
            let Ok(auth) = Auth::load(&replay_keys, 300) else {
                bail!("invalid INGEST_REPLAY_KEYS_FILE");
            };
            Some(auth.with_headers(replay_headers()))
        };
        let intake = server::Config {
            instance: common.instance_id.clone(),
            max_body: positive_size("INGEST_MAX_BODY_BYTES", "16MiB")?,
            max_decoded: positive_size("INGEST_MAX_DECOMPRESSED_BYTES", "64MiB")?,
            inflight,
            inflight_bytes: positive_size("INGEST_INFLIGHT_BYTES", "768MiB")?,
            gate: gate::Config {
                max_past: duration("GATE_MAX_PAST", "24h")?,
                max_future: duration("GATE_MAX_FUTURE", "5m")?,
            },
            replay,
        };
        intake.validate_budget()?;
        let raw_replicas = replicas("JS_REPLICAS", "1")?;
        let mut options = Options {
            stream: String::new(),
            max_age: duration("JS_MAX_AGE", "45m")?,
            max_bytes: positive_size("JS_MAX_BYTES", "60GiB")?,
            replicas: raw_replicas,
            retention: RetentionPolicy::Limits,
            discard: DiscardPolicy::New,
            quarantine_age: positive_duration("QUARANTINE_MAX_AGE", "168h")?,
            quarantine_bytes: positive_size("QUARANTINE_MAX_BYTES", "1GiB")?,
            quarantine_replicas: replicas("QUARANTINE_REPLICAS", &raw_replicas.to_string())?,
            publish_retry_total: positive_duration("PUBLISH_RETRY_TOTAL", "3s")?,
        };
        let flex_lease_max_age = flex_lease_max_age(&common.pipeline_mode)?;
        let backend = if common.pipeline_mode == "jetstream" {
            options.retention = match lookup("JS_RETENTION", "limits")?.as_str() {
                "limits" => RetentionPolicy::Limits,
                "interest" => RetentionPolicy::Interest,
                _ => bail!("invalid JS_RETENTION: expected limits or interest"),
            };
            options.discard = match lookup("JS_DISCARD", "new")?.as_str() {
                "new" => DiscardPolicy::New,
                "old" => DiscardPolicy::Old,
                _ => bail!("invalid JS_DISCARD: expected new or old"),
            };
            let endpoint = lookup("NATS_URL", "")?;
            if endpoint.is_empty() {
                bail!("NATS_URL is required");
            }
            natsx::validate_url(&endpoint)?;
            options.stream = lookup("INGEST_STREAM", "")?;
            if options.stream.is_empty() {
                bail!("INGEST_STREAM is required");
            }
            if options
                .stream
                .contains(['>', '*', '.', ' ', '/', '\\', '\t', '\r', '\n'])
            {
                bail!("invalid INGEST_STREAM");
            }
            BackendSettings::JetStream {
                options,
                lease_grace: lease_gate()?,
                flex_lease_max_age,
            }
        } else {
            dbx::Settings::load()?;
            BackendSettings::Database {
                fence: Fence::from_env(&common.site_id)?,
            }
        };
        Ok(Self {
            common,
            intake,
            backend,
        })
    }

    pub fn log(&self) {
        let version = option_env!("IMAGE_REVISION").unwrap_or("unknown");
        let intake = &self.intake;
        match &self.backend {
            BackendSettings::JetStream {
                options,
                lease_grace,
                flex_lease_max_age,
            } => tracing::info!(
                version,
                mode = self.common.pipeline_mode,
                max_body_bytes = intake.max_body,
                max_decoded_bytes = intake.max_decoded,
                max_inflight = intake.inflight,
                inflight_bytes = intake.inflight_bytes,
                gate_max_past = ?intake.gate.max_past,
                gate_max_future = ?intake.gate.max_future,
                replay_enabled = intake.replay.is_some(),
                stream = options.stream,
                js_retention = format!("{:?}", options.retention).to_lowercase(),
                js_discard = format!("{:?}", options.discard).to_lowercase(),
                js_replicas = options.replicas,
                quarantine_replicas = options.quarantine_replicas,
                js_max_age = ?options.max_age,
                js_max_bytes = options.max_bytes,
                publish_retry_total = ?options.publish_retry_total,
                lease_gate = ?lease_grace.unwrap_or_default(),
                flex_active_lease = flex_lease_max_age.is_some(),
                "ingest started"
            ),
            BackendSettings::Database { fence } => tracing::info!(
                version,
                mode = self.common.pipeline_mode,
                max_body_bytes = intake.max_body,
                max_decoded_bytes = intake.max_decoded,
                max_inflight = intake.inflight,
                inflight_bytes = intake.inflight_bytes,
                gate_max_past = ?intake.gate.max_past,
                gate_max_future = ?intake.gate.max_future,
                replay_enabled = intake.replay.is_some(),
                write_fence = fence.is_some(),
                "ingest started"
            ),
        }
    }
}

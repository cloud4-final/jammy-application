use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use jammy_common::config::{Common, lookup, parse_duration, parse_list, positive_size};
use jammy_common::leasefence::Fence;
use jammy_common::{dbx, natsx};

pub struct Settings {
    pub common: Common,
    pub streams: Vec<String>,
    pub consumer: String,
    pub ack_wait: Duration,
    pub state_flush: Duration,
    pub lookback: Duration,
    pub max_pending: i64,
    pub max_deliver: i64,
    pub fetch: usize,
    pub decode_limit: usize,
    pub ratio: f64,
    pub database: dbx::Settings,
    pub fence: Option<Fence>,
}

fn interval(name: &str, fallback: &str) -> Result<Duration> {
    match parse_duration(name, &lookup(name, fallback)?) {
        Ok(value) if !value.is_zero() || name == "GATE_MAX_PAST" => Ok(value),
        _ => bail!("invalid {name}"),
    }
}

fn count(name: &str, fallback: &str) -> Result<i64> {
    match lookup(name, fallback)?.parse::<u32>() {
        Ok(value) if value > 0 && value <= i32::MAX as u32 => Ok(value.into()),
        _ => bail!("invalid {name}"),
    }
}

impl Settings {
    pub fn load() -> Result<Self> {
        let common = Common::load()?;
        let fence = Fence::from_env(&common.site_id)?;
        let ack_wait = interval("ACK_WAIT_SECONDS", "30")?;
        let state_flush = interval("STATE_FLUSH_SECONDS", "1")?;
        let lookback = interval("GATE_MAX_PAST", "24h")?;
        let max_pending = count("MAX_ACK_PENDING", "1000")?;
        let max_deliver = count("PROCESSOR_MAX_DELIVER", "10")?;
        let fetch = count("FETCH_BATCH", "64")? as usize;
        let consumer = lookup("CONSUMER_NAME", "processor")?;
        if consumer.is_empty() {
            bail!("CONSUMER_NAME is required");
        }
        let ratio = match lookup("ANOMALY_DROP_RATIO", "0.5")?.parse::<f64>() {
            Ok(value) if value > 0.0 && value <= 1.0 => value,
            _ => bail!("invalid ANOMALY_DROP_RATIO"),
        };
        let (mut streams, mut decode_limit) = (Vec::new(), 0);
        if common.pipeline_mode == "jetstream" {
            decode_limit = positive_size("INGEST_MAX_DECOMPRESSED_BYTES", "64MiB")? as usize;
            streams = parse_list(&lookup("NATS_STREAMS", "")?)
                .map_err(|error| anyhow!("invalid NATS_STREAMS: {error:#}"))?;
            for (index, stream) in streams.iter().enumerate() {
                if streams[..index].contains(stream) {
                    bail!("invalid NATS_STREAMS: duplicate stream {stream:?}");
                }
            }
            let endpoint = lookup("NATS_URL", "")?;
            if endpoint.is_empty() {
                bail!("NATS_URL is required");
            }
            natsx::validate_url(&endpoint)?;
        }
        let database = dbx::Settings::load()?;
        Ok(Self {
            common,
            streams,
            consumer,
            ack_wait,
            state_flush,
            lookback,
            max_pending,
            max_deliver,
            fetch,
            decode_limit,
            ratio,
            database,
            fence,
        })
    }

    pub fn log(&self) {
        tracing::info!(
            version = option_env!("IMAGE_REVISION").unwrap_or("unknown"),
            mode = self.common.pipeline_mode,
            streams = ?self.streams,
            consumer = self.consumer,
            fetch_batch = self.fetch,
            max_ack_pending = self.max_pending,
            max_deliver = self.max_deliver,
            ack_wait = ?self.ack_wait,
            state_flush = ?self.state_flush,
            gate_max_past = ?self.lookback,
            decode_limit_bytes = self.decode_limit,
            db_pool_max = self.database.max(),
            write_fence = self.fence.is_some(),
            "processor started"
        );
    }
}

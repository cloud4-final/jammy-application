use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Result, anyhow, bail, ensure};
use aws_sdk_s3::config::Credentials;
use aws_sdk_s3::types::StorageClass;
use jammy_common::config::{
    Common, lookup, parse_bool, parse_duration, parse_list, parse_size, required,
};
use jammy_common::{dbx, natsx};
use jammy_s3::normalize_prefix;

const OVERHEAD: Duration = Duration::from_secs(60);
const LONGEST: Duration = Duration::from_nanos(i64::MAX as u64);

#[derive(Clone, Debug, PartialEq)]
pub struct SecondarySettings {
    pub endpoint: Option<String>,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub storage_class: String,
    pub stream: String,
    pub subject: String,
    pub path_style: bool,
    pub max_bytes: i64,
    pub cache_bytes: i64,
    pub concurrency: usize,
}

pub struct Settings {
    pub common: Common,
    pub streams: Vec<String>,
    pub consumer: String,
    pub stage: PathBuf,
    pub bucket: String,
    pub prefix: String,
    pub flush_interval: Duration,
    pub lateness: Duration,
    pub ack_wait: Duration,
    pub flush_bytes: usize,
    pub upload_bps: u64,
    pub zstd_level: i32,
    pub database: Option<dbx::Settings>,
    pub primary: Option<Credentials>,
    pub secondary: Option<SecondarySettings>,
}

fn size(name: &str, fallback: &str) -> Result<i64> {
    parse_size(&lookup(name, fallback)?).map_err(|_| anyhow!("invalid {name}"))
}

fn nats_url(missing: &str) -> Result<()> {
    let endpoint = lookup("NATS_URL", "")?;
    ensure!(!endpoint.is_empty(), "{missing}");
    natsx::validate_url(&endpoint)?;
    Ok(())
}

fn streams() -> Result<Vec<String>> {
    nats_url("NATS_URL is required")?;
    let streams = parse_list(&lookup("NATS_STREAMS", "")?)
        .map_err(|error| anyhow!("invalid NATS_STREAMS: {error:#}"))?;
    for (index, stream) in streams.iter().enumerate() {
        if streams[..index].contains(stream) {
            bail!("invalid NATS_STREAMS: duplicate stream {stream:?}");
        }
    }
    Ok(streams)
}

fn ack_wait(flush: Duration) -> Result<Duration> {
    const NAME: &str = "ACK_WAIT_SECONDS";
    let mut fallback = String::new();
    if flush > (LONGEST - OVERHEAD) / 3 {
        let set =
            std::env::var_os(NAME).is_some() || std::env::var_os(format!("{NAME}_FILE")).is_some();
        ensure!(
            set,
            "ARCHIVE_FLUSH_SECONDS is too large to derive ACK_WAIT_SECONDS"
        );
    } else {
        fallback = (flush * 3 + OVERHEAD).as_secs().to_string();
    }
    match parse_duration(NAME, &lookup(NAME, &fallback)?) {
        Ok(wait) if !wait.is_zero() => Ok(wait),
        _ => bail!("invalid {NAME}"),
    }
}

fn primary_credentials() -> Result<Option<Credentials>> {
    let key = lookup("S3_PRIMARY_ACCESS_KEY_ID", "")?;
    let secret = lookup("S3_PRIMARY_SECRET_ACCESS_KEY", "")?;
    ensure!(
        key.is_empty() == secret.is_empty(),
        "S3_PRIMARY_ACCESS_KEY_ID and S3_PRIMARY_SECRET_ACCESS_KEY must be set together"
    );
    Ok((!key.is_empty()).then(|| Credentials::new(key, secret, None, None, "archive-primary")))
}

impl SecondarySettings {
    fn load(common: &Common, primary_prefix: &str) -> Result<Self> {
        let site = &common.site_id;
        let endpoint = lookup("S3_SECONDARY_ENDPOINT", "")?;
        let region = lookup("S3_SECONDARY_REGION", "")?;
        let bucket = lookup("S3_SECONDARY_BUCKET", "")?;
        ensure!(
            !region.trim().is_empty() && !bucket.trim().is_empty(),
            "S3_SECONDARY_REGION and S3_SECONDARY_BUCKET are required"
        );
        if !endpoint.is_empty() {
            let valid = url::Url::parse(&endpoint).is_ok_and(|url| {
                matches!(url.scheme(), "http" | "https")
                    && url.host_str().is_some_and(|host| !host.is_empty())
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none_or(str::is_empty)
                    && url.fragment().is_none_or(str::is_empty)
            });
            ensure!(valid, "invalid S3_SECONDARY_ENDPOINT");
        }
        let path_style = parse_bool(&lookup("S3_SECONDARY_FORCE_PATH_STYLE", "false")?)
            .map_err(|error| anyhow!("invalid S3_SECONDARY_FORCE_PATH_STYLE: {error:#}"))?;
        let storage_class = lookup("S3_SECONDARY_STORAGE_CLASS", "STANDARD")?;
        ensure!(
            StorageClass::values().contains(&storage_class.as_str()),
            "invalid S3_SECONDARY_STORAGE_CLASS"
        );
        let stream = lookup(
            "ARCHIVE_SECONDARY_STREAM",
            &format!("archive-secondary-{site}"),
        )?;
        ensure!(
            !stream.is_empty()
                && !stream.contains(['.', '*', '>', '/', '\\', ' ', '\t', '\r', '\n']),
            "invalid ARCHIVE_SECONDARY_STREAM"
        );
        ensure!(
            !site.contains(['.', '*', '>', ' ', '\t', '\r', '\n']),
            "SITE_ID must be one JetStream subject token when secondary archiving is enabled"
        );
        let concurrency = lookup("ARCHIVE_SECONDARY_CONCURRENCY", "2")?
            .parse()
            .ok()
            .filter(|count| *count > 0)
            .ok_or_else(|| anyhow!("ARCHIVE_SECONDARY_CONCURRENCY must be positive"))?;
        let max_bytes = size("ARCHIVE_SECONDARY_MAX_BYTES", "1GiB")?;
        let cache_bytes = size("ARCHIVE_SECONDARY_CACHE_BYTES", "256MiB")?;
        ensure!(
            max_bytes > 0,
            "ARCHIVE_SECONDARY_MAX_BYTES must be positive"
        );
        if common.pipeline_mode == "direct-db" {
            nats_url("NATS_URL is required when secondary archiving is enabled")?;
        }
        Ok(Self {
            endpoint: (!endpoint.is_empty()).then_some(endpoint),
            region,
            bucket,
            prefix: normalize_prefix(&lookup("S3_SECONDARY_PREFIX", primary_prefix)?),
            storage_class,
            stream,
            subject: format!("archive.secondary.{site}"),
            path_style,
            max_bytes,
            cache_bytes,
            concurrency,
        })
    }
}

impl Settings {
    pub fn load() -> Result<Self> {
        let common = Common::load()?;
        let consumer = lookup("CONSUMER_NAME", "archiver")?;
        ensure!(!consumer.is_empty(), "CONSUMER_NAME is required");
        let stage = lookup("STAGE_DIR", "/stage")?;
        ensure!(!stage.is_empty(), "STAGE_DIR is required");
        let bucket = required("S3_BUCKET")?;
        let seconds = |name: &str, fallback: &str| parse_duration(name, &lookup(name, fallback)?);
        let flush_interval = seconds("ARCHIVE_FLUSH_SECONDS", "10")?;
        let lateness = seconds("SEAL_LATENESS", "10m")?;
        ensure!(
            !flush_interval.is_zero(),
            "ARCHIVE_FLUSH_SECONDS must be positive"
        );
        let flush_bytes = size("ARCHIVE_FLUSH_BYTES", "64MiB")?;
        let upload_bps = size("ARCHIVE_MAX_UPLOAD_BPS", "0")?;
        ensure!(flush_bytes > 0, "ARCHIVE_FLUSH_BYTES must be positive");
        let zstd_level = match lookup("ARCHIVE_ZSTD_LEVEL", "1")?.parse() {
            Ok(level @ 1..=22) => level,
            _ => bail!("ARCHIVE_ZSTD_LEVEL must be in 1..22"),
        };
        let prefix = jammy_s3::prefix()?;
        let (mut subscribed, mut database) = (Vec::new(), None);
        if common.pipeline_mode == "jetstream" {
            subscribed = streams()?;
        } else {
            database = Some(dbx::Settings::load()?);
        }
        let ack_wait = ack_wait(flush_interval)?;
        let primary = primary_credentials()?;
        let enabled = parse_bool(&lookup("ARCHIVE_SECONDARY_ENABLED", "false")?)
            .map_err(|error| anyhow!("invalid ARCHIVE_SECONDARY_ENABLED: {error:#}"))?;
        let mut secondary = None;
        if enabled {
            ensure!(
                primary.is_some(),
                "S3_PRIMARY_ACCESS_KEY_ID and S3_PRIMARY_SECRET_ACCESS_KEY are required when ARCHIVE_SECONDARY_ENABLED is true"
            );
            secondary = Some(SecondarySettings::load(&common, &prefix)?);
        }
        Ok(Self {
            common,
            streams: subscribed,
            consumer,
            stage: stage.into(),
            bucket,
            prefix,
            flush_interval,
            lateness,
            ack_wait,
            flush_bytes: flush_bytes as usize,
            upload_bps: upload_bps as u64,
            zstd_level,
            database,
            primary,
            secondary,
        })
    }

    pub async fn primary_client(&self) -> Result<aws_sdk_s3::Client> {
        jammy_s3::connect(self.primary.clone(), false).await
    }

    pub fn drain_budget(&self) -> Duration {
        let timeout = self.common.shutdown_timeout;
        timeout - Duration::from_secs(2).min(timeout / 4)
    }

    pub fn log(&self) {
        tracing::info!(
            version = option_env!("IMAGE_REVISION").unwrap_or("unknown"),
            mode = self.common.pipeline_mode,
            streams = ?self.streams,
            consumer = self.consumer,
            bucket = self.bucket,
            prefix = self.prefix,
            flush_interval = ?self.flush_interval,
            flush_bytes = self.flush_bytes,
            lateness = ?self.lateness,
            ack_wait = ?self.ack_wait,
            secondary = self.secondary.is_some(),
            "Archiver started"
        );
    }
}

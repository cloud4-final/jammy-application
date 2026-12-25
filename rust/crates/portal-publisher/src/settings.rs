use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use async_trait::async_trait;
use jammy_common::config::{Common, duration, lookup};
use jammy_common::dbx;
use jammy_common::lease::Election;

use crate::aws::{Connect, Store, Target};
use crate::relay::Relay;

#[derive(Clone, Debug)]
pub struct AwsSettings {
    pub bucket: String,
    pub region: String,
    pub profile: String,
    pub table: String,
    pub holder: String,
}

impl AwsSettings {
    fn load(bucket: &str) -> Result<Self> {
        Ok(Self {
            bucket: bucket.to_owned(),
            region: lookup("PORTAL_AWS_REGION", "ap-northeast-2")?,
            profile: lookup("PORTAL_AWS_PROFILE", "")?,
            table: lookup("PORTAL_AWS_LEASE_TABLE", "jammy-lease")?,
            holder: lookup("PORTAL_AWS_LEASE_HOLDER", "")?,
        })
    }
}

pub struct Unusable(anyhow::Error);

#[async_trait]
impl Connect for Unusable {
    async fn connect(&self) -> Result<Arc<dyn Store>> {
        bail!("{:#}", self.0)
    }
}

pub struct Settings {
    pub common: Common,
    pub bucket: String,
    pub prefix: String,
    pub interval: Duration,
    pub live_interval: Duration,
    pub aws_bucket: String,
    pub aws_prefix: String,
    pub relay_address: String,
    pub election: Option<Election>,
}

impl Settings {
    pub fn load() -> Result<Self> {
        let common = Common::load()?;
        let bucket = lookup("S3_BUCKET", "")?;
        let aws_bucket = match lookup("PORTAL_AWS_BUCKET", "") {
            Err(error) if bucket.is_empty() => return Err(error),
            found => found.unwrap_or_default(),
        };
        if bucket.is_empty() && aws_bucket.is_empty() {
            bail!("S3_BUCKET is required");
        }
        let portal = lookup("PORTAL_PREFIX", "portal")?;
        let aws_prefix = jammy_s3::normalize_prefix(&portal);
        let prefix = jammy_s3::prefix()? + &aws_prefix;
        let interval = duration("PORTAL_INTERVAL_SECONDS", "60")
            .map_err(|_| anyhow!("invalid PORTAL_INTERVAL_SECONDS"))?;
        if interval < Duration::from_secs(1) {
            bail!("PORTAL_INTERVAL_SECONDS must be positive");
        }
        if interval < Duration::from_secs(20) {
            bail!("PORTAL_INTERVAL_SECONDS must be at least 20");
        }
        let live_interval = duration("PORTAL_LIVE_INTERVAL_SECONDS", "0")
            .map_err(|_| anyhow!("invalid PORTAL_LIVE_INTERVAL_SECONDS"))?;
        if !live_interval.is_zero() && aws_bucket.is_empty() {
            bail!("PORTAL_LIVE_INTERVAL_SECONDS requires PORTAL_AWS_BUCKET");
        }
        let relay_address = lookup("PORTAL_RELAY_ADDR", "")?;
        if !relay_address.is_empty() && aws_bucket.is_empty() {
            bail!("PORTAL_RELAY_ADDR requires PORTAL_AWS_BUCKET");
        }
        let election = Election::load()?;
        dbx::Settings::load()?;
        Ok(Self {
            common,
            bucket,
            prefix,
            interval,
            live_interval,
            aws_bucket,
            aws_prefix,
            relay_address,
            election,
        })
    }

    pub fn aws(&self) -> Result<AwsSettings> {
        AwsSettings::load(&self.aws_bucket)
    }

    fn connect(&self) -> Box<dyn Connect> {
        match self.aws() {
            Ok(settings) => Box::new(settings),
            Err(error) => Box::new(Unusable(error)),
        }
    }

    pub fn target(&self) -> Target {
        Target::new(self.connect(), &self.aws_prefix)
    }

    pub fn relay(&self) -> Relay {
        Relay::new(self.connect(), &self.aws_prefix)
    }

    pub fn log(&self) {
        let mode = if self.election.is_some() {
            "kubernetes"
        } else {
            "disabled"
        };
        tracing::info!(
            interval_s = self.interval.as_secs(),
            live_interval = ?self.live_interval,
            bucket = self.bucket,
            prefix = self.prefix.trim_end_matches('/'),
            leader_election = mode,
            admin_port = self.common.admin_port,
            "portal-publisher started"
        );
    }
}

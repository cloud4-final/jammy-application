use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use jammy_common::config::{Common, duration, lookup, required};
use jammy_common::dbx;
use jammy_common::lease::Election;

pub struct Settings {
    pub common: Common,
    pub bucket: String,
    pub prefix: String,
    pub interval: Duration,
    pub election: Option<Election>,
}

impl Settings {
    pub fn load() -> Result<Self> {
        let common = Common::load()?;
        let bucket = required("S3_BUCKET")?;
        let portal = lookup("PORTAL_PREFIX", "portal")?;
        let prefix = jammy_s3::prefix()? + &jammy_s3::normalize_prefix(&portal);
        let interval = duration("PORTAL_INTERVAL_SECONDS", "60")
            .map_err(|_| anyhow!("invalid PORTAL_INTERVAL_SECONDS"))?;
        if interval < Duration::from_secs(1) {
            bail!("PORTAL_INTERVAL_SECONDS must be positive");
        }
        if interval < Duration::from_secs(20) {
            bail!("PORTAL_INTERVAL_SECONDS must be at least 20");
        }
        let election = Election::load()?;
        dbx::Settings::load()?;
        Ok(Self {
            common,
            bucket,
            prefix,
            interval,
            election,
        })
    }

    pub fn log(&self) {
        let mode = if self.election.is_some() {
            "kubernetes"
        } else {
            "disabled"
        };
        tracing::info!(
            interval_s = self.interval.as_secs(),
            bucket = self.bucket,
            prefix = self.prefix.trim_end_matches('/'),
            leader_election = mode,
            admin_port = self.common.admin_port,
            "portal-publisher started"
        );
    }
}

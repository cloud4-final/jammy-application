use std::net::IpAddr;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use jammy_common::config::{Common, lookup};
use jammy_common::lease::Election;

pub struct Cluster {
    pub election: Election,
    pub state: String,
    pub identity: String,
}

pub struct Settings {
    pub common: Common,
    pub delay: Duration,
    pub fail_ratio: f64,
    pub cluster: Option<Cluster>,
}

fn needed(name: &str) -> Result<String> {
    let value = lookup(name, "")?;
    if value.is_empty() {
        bail!("{name} is required when LEADER_ELECTION=kubernetes");
    }
    Ok(value)
}

fn cluster(common: &Common) -> Result<Option<Cluster>> {
    if lookup("LEADER_ELECTION", "disabled")? != "kubernetes" {
        Election::load()?;
        return Ok(None);
    }
    let pod = needed("POD_IP")?;
    let host = match pod.parse() {
        Ok(IpAddr::V6(address)) => format!("[{address}]"),
        _ => pod,
    };
    let state = needed("PLANTSIM_STATE_CONFIGMAP")?;
    let identity = format!("{}@{host}:{}", common.instance_id, common.http_port);
    Ok(Election::load()?.map(|election| Cluster {
        election,
        state,
        identity,
    }))
}

impl Settings {
    pub fn load() -> Result<Self> {
        let common = Common::load()?;
        let delay = lookup("PLANTSIM_DELAY_MS", "0")?
            .parse()
            .map_err(|_| anyhow!("PLANTSIM_DELAY_MS must be a nonnegative millisecond duration"))?;
        let fail_ratio = lookup("PLANTSIM_FAIL_RATIO", "0")?.parse().ok();
        let Some(fail_ratio) = fail_ratio.filter(|ratio| (0.0..=1.0).contains(ratio)) else {
            bail!("PLANTSIM_FAIL_RATIO must be a number in [0, 1]");
        };
        let cluster = cluster(&common)?;
        Ok(Self {
            common,
            delay: Duration::from_millis(delay),
            fail_ratio,
            cluster,
        })
    }
}

use anyhow::{Result, anyhow, bail};
use jammy_common::config::{Common, boolean, lookup, positive_size};
use jammy_common::dbx;
use jammy_common::hmacauth::Auth;
use jammy_common::leasefence::Fence;

use crate::api::Options;

pub struct Settings {
    pub common: Common,
    pub auth: Auth,
    pub options: Options,
    pub control_events: bool,
    pub fence: Option<Fence>,
}

fn names(name: &str, fallback: &[String]) -> Result<Vec<String>> {
    let value = lookup(name, &fallback.join(","))?;
    let mut items: Vec<String> = Vec::new();
    for item in value.split(',').map(str::trim) {
        if !item.is_empty() && !items.iter().any(|known| known == item) {
            items.push(item.to_owned());
        }
    }
    if items.is_empty() {
        bail!("invalid {name}: must not be empty");
    }
    Ok(items)
}

impl Settings {
    pub fn load() -> Result<Self> {
        let common = Common::load()?;
        let auth = Auth::from_env()?;
        let defaults = Options::default();
        let max_body = positive_size("INSTRUCTION_MAX_BODY_BYTES", "65536")
            .map_err(|_| anyhow!("invalid INSTRUCTION_MAX_BODY_BYTES"))?;
        let options = Options {
            max_body: usize::try_from(max_body)?,
            epoch_headers: names("LEASE_EPOCH_HEADER", &defaults.epoch_headers)?,
            id_fields: names("INSTRUCTION_ID_FIELD", &defaults.id_fields)?,
            post_paths: names("INSTRUCTION_POST_PATHS", &defaults.post_paths)?,
        };
        if options.post_paths.iter().any(|path| !path.starts_with('/')) {
            bail!("invalid INSTRUCTION_POST_PATHS: entries must start with '/'");
        }
        let control_events = boolean("CONTROL_EVENTS_ENABLED", "false")
            .map_err(|_| anyhow!("invalid CONTROL_EVENTS_ENABLED"))?;
        let fence = Fence::from_env(&common.site_id)?;
        dbx::Settings::load()?;
        Ok(Self {
            common,
            auth,
            options,
            control_events,
            fence,
        })
    }

    pub fn log(&self, pool_max: usize) {
        tracing::info!(
            http_port = self.common.http_port,
            admin_port = self.common.admin_port,
            pool_max,
            write_fence = self.fence.is_some(),
            control_events = self.control_events,
            max_body_bytes = self.options.max_body,
            post_paths = ?self.options.post_paths,
            "instruction-api starting"
        );
    }
}

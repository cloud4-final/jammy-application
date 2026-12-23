use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use jammy_common::config::{Common, lookup, parse_bool, parse_duration, parse_size};
use jammy_common::hmacauth::Auth;
use jammy_common::{dbx, natsx};

use crate::lease;
use crate::relay;

pub struct LeaseSettings {
    pub table: String,
    pub endpoint: String,
    pub key: (String, String),
    pub options: lease::Options,
    pub liveness: Duration,
}

pub struct SqsSettings {
    pub url: String,
    pub endpoint: String,
    pub auth: Auth,
}

pub struct Settings {
    pub common: Common,
    pub gateway_url: String,
    pub command_timeout: Duration,
    pub cycle_timeout: Duration,
    pub poll: Duration,
    pub grace: Duration,
    pub state_max_age: Duration,
    pub ranking: Option<Duration>,
    pub tolerance: String,
    pub control_events: Option<relay::Settings>,
    pub lease: Option<LeaseSettings>,
    pub sqs: Option<SqsSettings>,
    pub database: dbx::Settings,
}

fn invalid<T, E>(name: &str) -> impl FnOnce(E) -> Result<T> {
    let message = format!("invalid {name}");
    move |_| bail!(message)
}

fn seconds(name: &str, fallback: &str) -> Result<Duration> {
    parse_duration(name, &lookup(name, fallback)?).or_else(invalid(name))
}

fn positive(name: &str, fallback: &str) -> Result<Duration> {
    let value = seconds(name, fallback)?;
    if value.is_zero() {
        bail!("{name} must be positive");
    }
    Ok(value)
}

fn needed(name: &str, fallback: &str) -> Result<String> {
    let value = lookup(name, fallback)?;
    if value.is_empty() {
        bail!("{name} is required");
    }
    Ok(value)
}

fn is_http(value: &str) -> bool {
    url::Url::parse(value).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some_and(|host| !host.is_empty())
    })
}

fn endpoint(name: &str) -> Result<String> {
    let value = lookup(name, "")?;
    if !value.is_empty() && !is_http(&value) {
        bail!("invalid {name}");
    }
    Ok(value)
}

fn is_ratio(value: &str) -> bool {
    let (whole, fraction) = match value.split_once('.') {
        Some((whole, fraction)) if !fraction.is_empty() => (whole, fraction),
        Some(_) => return false,
        None => (value, ""),
    };
    let zero = fraction.bytes().all(|byte| byte == b'0');
    let digits = fraction.bytes().all(|byte| byte.is_ascii_digit());
    digits && ((whole == "0" && !zero) || (whole == "1" && zero))
}

fn load_relay() -> Result<relay::Settings> {
    let stream = needed("CONTROL_EVENTS_STREAM", "")?;
    if stream.contains(|char: char| ">*. /\\\t\r\n".contains(char)) {
        bail!("invalid CONTROL_EVENTS_STREAM");
    }
    let name = "CONTROL_EVENTS_MAX_AGE";
    let max_age = parse_duration(name, &lookup(name, "168h")?).or_else(invalid(name))?;
    if max_age.is_zero() {
        bail!("{name} must be positive");
    }
    let name = "CONTROL_EVENTS_MAX_BYTES";
    let max_bytes = parse_size(&lookup(name, "1GiB")?).or_else(invalid(name))?;
    if max_bytes <= 0 {
        bail!("invalid {name}");
    }
    natsx::validate_url(&needed("NATS_URL", "")?)?;
    let replicas = match lookup("CONTROL_EVENTS_REPLICAS", "1")?.parse() {
        Ok(replicas) if (1..=5).contains(&replicas) => replicas,
        _ => bail!("invalid CONTROL_EVENTS_REPLICAS"),
    };
    if lookup("DB_POOL_MAX", "10")?
        .parse::<i64>()
        .is_ok_and(|max| max < 2)
    {
        bail!("DB_POOL_MAX must be at least 2");
    }
    Ok(relay::Settings {
        stream,
        max_age,
        max_bytes,
        replicas,
    })
}

fn load_lease(site_id: &str) -> Result<Option<LeaseSettings>> {
    match needed("LEASE_MODE", "")?.as_str() {
        "disabled" => return Ok(None),
        "dynamodb" => {}
        _ => bail!("invalid LEASE_MODE"),
    }
    let interval = |name: &str, fallback: &str| {
        let value = seconds(name, fallback)?;
        if value.is_zero() {
            bail!("invalid {name}");
        }
        Ok(value)
    };
    let table = needed("LEASE_TABLE", "")?;
    let name = "LEASE_AUTO_ACQUIRE";
    let auto_acquire = parse_bool(&needed(name, "")?).or_else(invalid(name))?;
    let ttl = interval("LEASE_TTL_SECONDS", "15")?;
    let renew = interval("LEASE_RENEW_SECONDS", "5")?;
    if renew >= ttl {
        bail!("LEASE_RENEW_SECONDS must be positive and less than LEASE_TTL_SECONDS");
    }
    let fence = interval("LEASE_FENCE_SECONDS", "10")?;
    if fence >= ttl {
        bail!("LEASE_FENCE_SECONDS must be less than LEASE_TTL_SECONDS");
    }
    let holder = needed("LEASE_HOLDER", site_id)?;
    let key = (
        needed("LEASE_KEY_NAME", "lease_id")?,
        needed("LEASE_KEY_VALUE", "db-primary")?,
    );
    let endpoint = endpoint("DYNAMODB_ENDPOINT")?;
    let liveness = positive("LEASE_LIVENESS_SECONDS", "20")?;
    let floor = ttl.min(Duration::from_secs(15));
    if liveness < floor {
        let floor = floor.as_secs();
        bail!("LEASE_LIVENESS_SECONDS must be at least {floor}");
    }
    Ok(Some(LeaseSettings {
        table,
        endpoint,
        key,
        options: lease::Options {
            holder,
            auto_acquire,
            ttl,
            renew,
            fence,
            clock: Arc::new(Instant::now),
        },
        liveness,
    }))
}

impl Settings {
    pub fn load() -> Result<Self> {
        let common = Common::load()?;
        let gateway_url = needed("PLANT_GATEWAY_URL", "")?;
        if !is_http(&gateway_url) {
            bail!("invalid PLANT_GATEWAY_URL");
        }
        let command_timeout = positive("COMMAND_TIMEOUT_SECONDS", "10")?;
        let poll = positive("DISPATCH_POLL_SECONDS", "1")?;
        let cycle_timeout = positive("DISPATCH_CYCLE_TIMEOUT_SECONDS", "60")?;
        let statement_timeout = positive("DISPATCH_DB_STATEMENT_TIMEOUT_SECONDS", "15")?;
        let lock_timeout = positive("DISPATCH_DB_LOCK_TIMEOUT_SECONDS", "3")?;
        let grace = seconds("COMPLIANCE_GRACE_SECONDS", "120")?;
        let state_max_age = seconds("ALLOCATION_STATE_MAX_AGE", "900s")?;
        let ranked = match lookup("ALLOCATION_MODE", "proportional")?.as_str() {
            "proportional" => false,
            "ranking" => true,
            _ => bail!("ALLOCATION_MODE must be proportional or ranking"),
        };
        let lookback = seconds("RANKING_ABNORMAL_LOOKBACK", "15m")?;
        let tolerance = lookup("COMPLIANCE_TOLERANCE", "0.05")?;
        if !is_ratio(&tolerance) {
            bail!("invalid COMPLIANCE_TOLERANCE");
        }
        let control_events = match lookup("CONTROL_EVENTS_ENABLED", "false")?.as_str() {
            "true" => Some(load_relay()?),
            "false" => None,
            _ => bail!("CONTROL_EVENTS_ENABLED must be true or false"),
        };
        let lease = load_lease(&common.site_id)?;
        let sqs_url = lookup("SQS_QUEUE_URL", "")?;
        let sqs_endpoint = endpoint("SQS_ENDPOINT")?;
        let sqs = if sqs_url.is_empty() {
            None
        } else {
            Some(SqsSettings {
                url: sqs_url,
                endpoint: sqs_endpoint,
                auth: Auth::from_env()?,
            })
        };
        let database = dbx::Settings::load()?.options(&format!(
            "-c statement_timeout={} -c lock_timeout={} -c tcp_keepalives_idle=10 \
             -c tcp_keepalives_interval=5 -c tcp_keepalives_count=3 -c tcp_user_timeout=15000",
            statement_timeout.as_millis(),
            lock_timeout.as_millis()
        ));
        Ok(Self {
            common,
            gateway_url,
            command_timeout,
            cycle_timeout,
            poll,
            grace,
            state_max_age,
            ranking: ranked.then_some(lookback),
            tolerance,
            control_events,
            lease,
            sqs,
            database,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_ratios_up_to_one() {
        for valid in ["0.05", "0.12", "1", "1.000", "0.5"] {
            assert!(is_ratio(valid), "{valid}");
        }
        for invalid in [
            "0", "0.000", "1.01", "2", "NaN", "-0.1", ".5", "0.", "01", "", "1e-2", "1.",
        ] {
            assert!(!is_ratio(invalid), "{invalid}");
        }
    }
}

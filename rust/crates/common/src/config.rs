use std::time::Duration;

use anyhow::{Result, anyhow, bail};

#[derive(Clone, Debug)]
pub struct Common {
    pub site_id: String,
    pub instance_id: String,
    pub http_port: u16,
    pub admin_port: u16,
    pub log_level: String,
    pub shutdown_timeout: Duration,
    pub pipeline_mode: String,
}

pub fn lookup(name: &str, fallback: &str) -> Result<String> {
    if let Some(path) = std::env::var_os(format!("{name}_FILE")).filter(|p| !p.is_empty()) {
        let data = std::fs::read_to_string(path)
            .map_err(|_| anyhow!("{name}_FILE: cannot read setting"))?;
        return Ok(data.trim_end_matches(['\r', '\n']).to_owned());
    }
    match std::env::var(name) {
        Ok(value) => Ok(value),
        Err(std::env::VarError::NotPresent) => Ok(fallback.to_owned()),
        Err(_) => bail!("{name} is not valid UTF-8"),
    }
}

fn hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|name| name.trim().to_owned())
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_default()
}

fn port(name: &str, fallback: &str) -> Result<u16> {
    match parse_scaled(&lookup(name, fallback)?, 1) {
        Ok(number) if (1..=65535).contains(&number) => Ok(number as u16),
        _ => bail!("{name} must be between 1 and 65535"),
    }
}

impl Common {
    pub fn load() -> Result<Self> {
        let site_id = lookup("SITE_ID", "")?;
        let instance_id = lookup("INSTANCE_ID", &hostname())?;
        let log_level = lookup("LOG_LEVEL", "info")?;
        let pipeline_mode = lookup("PIPELINE_MODE", "jetstream")?;
        if site_id.is_empty() {
            bail!("SITE_ID is required");
        }
        if instance_id.is_empty() {
            bail!("INSTANCE_ID is empty and no hostname is available");
        }
        crate::logx::parse_level(&log_level)?;
        if pipeline_mode != "jetstream" && pipeline_mode != "direct-db" {
            bail!("invalid PIPELINE_MODE");
        }
        Ok(Self {
            site_id,
            instance_id,
            http_port: port("HTTP_PORT", "8080")?,
            admin_port: port("ADMIN_PORT", "9090")?,
            log_level,
            shutdown_timeout: duration("SHUTDOWN_TIMEOUT_SECONDS", "25")?,
            pipeline_mode,
        })
    }

    pub fn load_without_site() -> Result<Self> {
        let log_level = lookup("LOG_LEVEL", "info")?;
        crate::logx::parse_level(&log_level)?;
        Ok(Self {
            site_id: lookup("SITE_ID", "")?,
            instance_id: lookup("INSTANCE_ID", &hostname())?,
            http_port: 0,
            admin_port: port("ADMIN_PORT", "9090")?,
            log_level,
            shutdown_timeout: Duration::ZERO,
            pipeline_mode: String::new(),
        })
    }
}

fn parse_scaled(value: &str, scale: i64) -> Result<i64> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        bail!("expected decimal digits");
    }
    value
        .parse::<i64>()
        .ok()
        .and_then(|number| number.checked_mul(scale))
        .ok_or_else(|| anyhow!("invalid or out-of-range integer"))
}

const NANOS: i64 = 1_000_000_000;

pub fn parse_duration(name: &str, value: &str) -> Result<Duration> {
    let (digits, unit) = if name.ends_with("_SECONDS") {
        (value, NANOS)
    } else if let Some(digits) = value.strip_suffix('s') {
        (digits, NANOS)
    } else if let Some(digits) = value.strip_suffix('m') {
        (digits, 60 * NANOS)
    } else if let Some(digits) = value.strip_suffix('h') {
        (digits, 3600 * NANOS)
    } else {
        bail!("invalid duration unit for {name:?}");
    };
    parse_scaled(digits, unit)
        .map(|nanos| Duration::from_nanos(nanos as u64))
        .map_err(|error| anyhow!("invalid duration for {name:?}: {error}"))
}

pub fn parse_size(value: &str) -> Result<i64> {
    for (suffix, bytes) in [("KiB", 1 << 10), ("MiB", 1 << 20), ("GiB", 1 << 30)] {
        if let Some(number) = value.strip_suffix(suffix) {
            return parse_scaled(number, bytes);
        }
    }
    parse_scaled(value, 1)
}

pub fn parse_list(value: &str) -> Result<Vec<String>> {
    value
        .split(',')
        .map(|item| {
            if item.is_empty() || item.contains(char::is_whitespace) {
                bail!("expected comma-separated nonempty items without spaces");
            }
            Ok(item.to_owned())
        })
        .collect()
}

pub fn parse_bool(value: &str) -> Result<bool> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => bail!("expected true or false"),
    }
}

pub fn required(name: &str) -> Result<String> {
    let value = lookup(name, "")?;
    if value.is_empty() {
        bail!("{name} is required");
    }
    Ok(value)
}

pub fn duration(name: &str, fallback: &str) -> Result<Duration> {
    parse_duration(name, &lookup(name, fallback)?)
}

pub fn positive_duration(name: &str, fallback: &str) -> Result<Duration> {
    let value = duration(name, fallback)?;
    if value.is_zero() {
        bail!("{name} must be positive");
    }
    Ok(value)
}

pub fn positive_size(name: &str, fallback: &str) -> Result<i64> {
    match parse_size(&lookup(name, fallback)?) {
        Ok(value) if value > 0 => Ok(value),
        _ => bail!("invalid {name}"),
    }
}

pub fn int_range(name: &str, fallback: &str, min: i64, max: i64) -> Result<i64> {
    match lookup(name, fallback)?.parse::<i64>() {
        Ok(number) if (min..=max).contains(&number) => Ok(number),
        _ => bail!("{name} must be from {min} to {max}"),
    }
}

pub fn boolean(name: &str, fallback: &str) -> Result<bool> {
    parse_bool(&lookup(name, fallback)?).map_err(|error| anyhow!("{name}: {error}"))
}

pub fn list(name: &str, fallback: &str) -> Result<Vec<String>> {
    parse_list(&lookup(name, fallback)?).map_err(|error| anyhow!("{name}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_cases() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../../contracts/testdata/env_cases.json"
        ))
        .unwrap();
        for case in cases {
            let input = case["input"].as_str().unwrap();
            let actual = match case["type"].as_str().unwrap() {
                "duration" => parse_duration(case["name"].as_str().unwrap_or("TEST"), input)
                    .map(|d| serde_json::json!(d.as_secs())),
                "size" => parse_size(input).map(|v| serde_json::json!(v)),
                "list" => parse_list(input).map(|v| serde_json::json!(v)),
                "boolean" => parse_bool(input).map(|v| serde_json::json!(v)),
                other => panic!("unknown case type {other}"),
            };
            if case["expect_error"] == true {
                assert!(actual.is_err(), "{case}");
            } else {
                assert_eq!(actual.unwrap(), case["expected"], "{case}");
            }
        }
    }
}

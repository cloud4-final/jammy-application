use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use prost::Message;

use crate::pb;

pub const REJECT_REASONS: [&str; 9] = [
    "bad_event_id",
    "bad_routing_key",
    "unknown_profile",
    "unsupported_version",
    "bad_event_time",
    "bad_payload",
    "out_of_range",
    "duplicate_in_batch",
    "bad_attrs",
];

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub max_past: Duration,
    pub max_future: Duration,
}

#[derive(Debug, Default)]
pub struct Verdict {
    pub accepted: Vec<usize>,
    pub primary_values: Vec<f64>,
    pub rejected: Vec<(usize, &'static str)>,
}

pub fn valid_identifier(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

pub fn valid_batch(batch: &pb::EventBatch) -> bool {
    valid_identifier(&batch.batch_id)
        && (batch.producer_id.is_empty() || valid_identifier(&batch.producer_id))
        && (1..=10_000).contains(&batch.events.len())
}

pub fn validate(batch: &pb::EventBatch, now: DateTime<Utc>, config: Config) -> Verdict {
    let past = config.max_past.as_nanos() as i128;
    let future = config.max_future.as_nanos() as i128;
    let now =
        i128::from(now.timestamp()) * 1_000_000_000 + i128::from(now.timestamp_subsec_nanos());
    let earliest = -((past - now).div_euclid(1_000_000));
    let latest = (now + future).div_euclid(1_000_000);

    let mut seen = HashSet::with_capacity(batch.events.len());
    let mut verdict = Verdict {
        accepted: Vec::with_capacity(batch.events.len()),
        primary_values: Vec::with_capacity(batch.events.len()),
        rejected: Vec::new(),
    };
    for (index, event) in batch.events.iter().enumerate() {
        if !valid_identifier(&event.event_id) {
            verdict.rejected.push((index, "bad_event_id"));
            continue;
        }
        let duplicate = !seen.insert(event.event_id.as_str());
        match validate_event(event, earliest, latest, duplicate) {
            Ok(value) => {
                verdict.accepted.push(index);
                verdict.primary_values.push(value);
            }
            Err(reason) => verdict.rejected.push((index, reason)),
        }
    }
    verdict
}

fn validate_event(
    event: &pb::Event,
    earliest: i128,
    latest: i128,
    duplicate: bool,
) -> Result<f64, &'static str> {
    if !valid_identifier(&event.routing_key) {
        return Err("bad_routing_key");
    }
    if !matches!(
        event.profile.as_str(),
        "solar" | "ess" | "datacenter" | "synth-small" | "synth-large"
    ) {
        return Err("unknown_profile");
    }
    if event.schema_version != 1 {
        return Err("unsupported_version");
    }
    if !(earliest..=latest).contains(&i128::from(event.event_time_unix_ms)) {
        return Err("bad_event_time");
    }
    let value = primary_value(event)?;
    if duplicate {
        return Err("duplicate_in_batch");
    }
    if event.attrs.len() > 16
        || event
            .attrs
            .iter()
            .any(|(k, v)| k.len() > 64 || v.len() > 64)
    {
        return Err("bad_attrs");
    }
    Ok(value)
}

fn primary_value(event: &pb::Event) -> Result<f64, &'static str> {
    let payload = event.payload.clone();
    match event.profile.as_str() {
        "solar" => {
            let reading = pb::SolarReading::decode(payload).map_err(|_| "bad_payload")?;
            if reading.asset_id != event.routing_key {
                return Err("bad_payload");
            }
            let valid = (0.0..=100_000.0).contains(&reading.power_kw)
                && (0.0..=1500.0).contains(&reading.irradiance_wm2)
                && (-40.0..=90.0).contains(&reading.temperature_c)
                && (pb::Status::Ok as i32..=pb::Status::Offline as i32).contains(&reading.status);
            valid.then_some(reading.power_kw).ok_or("out_of_range")
        }
        "ess" => {
            let reading = pb::EssReading::decode(payload).map_err(|_| "bad_payload")?;
            if reading.asset_id != event.routing_key {
                return Err("bad_payload");
            }
            let valid = (-100_000.0..=100_000.0).contains(&reading.power_kw)
                && (0.0..=100.0).contains(&reading.soc_pct)
                && reading.capacity_kwh.is_finite()
                && reading.capacity_kwh > 0.0
                && (pb::Status::Ok as i32..=pb::Status::Offline as i32).contains(&reading.status);
            valid.then_some(reading.power_kw).ok_or("out_of_range")
        }
        "datacenter" => {
            let reading = pb::DatacenterReading::decode(payload).map_err(|_| "bad_payload")?;
            if reading.asset_id != event.routing_key {
                return Err("bad_payload");
            }
            let valid = (0.0..=100_000.0).contains(&reading.power_kw)
                && (pb::Status::Ok as i32..=pb::Status::Offline as i32).contains(&reading.status);
            valid.then_some(reading.power_kw).ok_or("out_of_range")
        }
        "synth-small" => {
            let reading = pb::SynthSmall::decode(payload).map_err(|_| "bad_payload")?;
            (reading.value.is_finite() && reading.pad.len() <= 256)
                .then_some(reading.value)
                .ok_or("out_of_range")
        }
        "synth-large" => {
            let reading = pb::SynthLarge::decode(payload).map_err(|_| "bad_payload")?;
            (reading.value.is_finite() && reading.blob.len() <= 65_536)
                .then_some(reading.value)
                .ok_or("out_of_range")
        }
        _ => Err("unknown_profile"),
    }
}

pub fn project_primary_value(event: &pb::Event) -> anyhow::Result<f64> {
    let payload = event.payload.clone();
    Ok(match event.profile.as_str() {
        "solar" => pb::SolarReading::decode(payload)?.power_kw,
        "ess" => pb::EssReading::decode(payload)?.power_kw,
        "datacenter" => pb::DatacenterReading::decode(payload)?.power_kw,
        "synth-small" => pb::SynthSmall::decode(payload)?.value,
        "synth-large" => pb::SynthLarge::decode(payload)?.value,
        _ => anyhow::bail!("cannot decode payload for unknown profile"),
    })
}

pub fn project_soc_pct(event: &pb::Event) -> anyhow::Result<Option<f64>> {
    if event.profile != "ess" {
        return Ok(None);
    }
    Ok(Some(pb::EssReading::decode(event.payload.clone())?.soc_pct))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::decode_batch;
    use std::collections::BTreeMap;

    const CONFIG: Config = Config {
        max_past: Duration::from_secs(86_400),
        max_future: Duration::from_secs(300),
    };

    #[test]
    fn gate_cases() {
        let dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../contracts/testdata/gate_cases"
        );
        let cases = std::fs::read_to_string(format!("{dir}/cases.jsonl")).unwrap();
        let mut count = 0;
        for line in cases.lines() {
            let case: serde_json::Value = serde_json::from_str(line).unwrap();
            let name = case["name"].as_str().unwrap();
            let wire =
                std::fs::read(format!("{dir}/{}", case["input_file"].as_str().unwrap())).unwrap();
            let decoded = decode_batch(
                wire.into(),
                case["content_type"].as_str().unwrap(),
                case["content_encoding"].as_str().unwrap_or(""),
                16 << 20,
                64 << 20,
            );
            count += 1;
            let status = case["expect_status"].as_u64().unwrap();
            if status != 202 {
                assert_eq!(u64::from(decoded.unwrap_err().status), status, "{name}");
                continue;
            }
            let (batch, _) = decoded.unwrap_or_else(|error| panic!("{name}: {error:?}"));
            let now =
                DateTime::from_timestamp_millis(case["now_unix_ms"].as_i64().unwrap()).unwrap();
            let verdict = validate(&batch, now, CONFIG);
            let mut reasons = BTreeMap::new();
            for (_, reason) in &verdict.rejected {
                *reasons.entry(*reason).or_insert(0) += 1;
            }
            assert_eq!(
                verdict.accepted.len() as u64,
                case["expect_accepted"].as_u64().unwrap(),
                "{name}"
            );
            assert_eq!(
                verdict.rejected.len() as u64,
                case["expect_rejected"].as_u64().unwrap(),
                "{name}"
            );
            assert_eq!(
                verdict.primary_values.len(),
                verdict.accepted.len(),
                "{name}"
            );
            assert_eq!(serde_json::json!(reasons), case["expect_reasons"], "{name}");
        }
        assert!(count > 30);
    }

    fn event(id: &str, time: i64) -> pb::Event {
        pb::Event {
            event_id: id.into(),
            routing_key: "key".into(),
            profile: "synth-small".into(),
            schema_version: 1,
            event_time_unix_ms: time,
            ..Default::default()
        }
    }

    #[test]
    fn fractional_now_uses_inclusive_millisecond_bounds() {
        let now = DateTime::from_timestamp(1_795_392_000, 500_000).unwrap();
        let base = 1_795_392_000_000;
        let past = 86_400_000;
        let batch = pb::EventBatch {
            batch_id: "b".into(),
            events: vec![
                event("a", base - past),
                event("b", base - past + 1),
                event("c", base + 300_000),
                event("d", base + 300_001),
            ],
            ..Default::default()
        };
        assert_eq!(validate(&batch, now, CONFIG).accepted, [1, 2]);
    }

    #[test]
    fn invalid_first_event_still_claims_its_id() {
        let mut first = event("same", 1_795_392_000_000);
        first.schema_version = 2;
        let batch = pb::EventBatch {
            batch_id: "b".into(),
            events: vec![first, event("same", 1_795_392_000_000)],
            ..Default::default()
        };
        let now = DateTime::from_timestamp(1_795_392_000, 0).unwrap();
        assert_eq!(
            validate(&batch, now, CONFIG).rejected,
            [(0, "unsupported_version"), (1, "duplicate_in_batch")]
        );
    }
}

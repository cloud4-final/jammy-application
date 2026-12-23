use std::collections::HashMap;

use chrono::{DateTime, Datelike, SubsecRound, Utc};
use serde_json::value::RawValue;

#[derive(Debug, thiserror::Error)]
#[error("invalid_body")]
pub struct InvalidBody;

#[derive(Clone, Debug, PartialEq)]
pub struct Instruction {
    pub id: String,
    pub target_kw: String,
    pub target_milli: i64,
    pub valid_from: DateTime<Utc>,
    pub valid_until: DateTime<Utc>,
    pub basis_as_of: Option<DateTime<Utc>>,
    pub routing_keys: Option<Vec<String>>,
}

pub fn parse<S: AsRef<str>>(body: &[u8], id_fields: &[S]) -> Result<Instruction, InvalidBody> {
    parse_body(body, id_fields, false).ok_or(InvalidBody)
}

pub fn parse_dashboard(body: &[u8]) -> Result<Instruction, InvalidBody> {
    parse_body(body, &["instruction_id"], true).ok_or(InvalidBody)
}

pub fn format_kw(milli: i64) -> String {
    format!("{}.{:03}", milli / 1000, milli % 1000)
}

fn parse_body<S: AsRef<str>>(body: &[u8], id_fields: &[S], dashboard: bool) -> Option<Instruction> {
    let fields: HashMap<String, &RawValue> = serde_json::from_slice(body).ok()?;
    let text = |name: &str| serde_json::from_str::<String>(fields.get(name)?.get()).ok();
    let selected = id_fields
        .iter()
        .map(AsRef::as_ref)
        .find(|name| fields.contains_key(*name))?;
    let id = if fields[selected].get() != "null" {
        text(selected)?
    } else if id_fields
        .iter()
        .any(|name| name.as_ref() == "instruction_id")
    {
        text("instruction_id")?
    } else {
        return None;
    };
    let target_kw = text("target_reduction_kw")?;
    let target_milli = parse_kw(&target_kw).filter(|milli| *milli > 0)?;
    let valid_from = parse_time(&text("valid_from")?, dashboard)?;
    let valid_until = parse_time(&text("valid_until")?, dashboard)?;
    let routing_keys = match fields.get("routing_keys") {
        Some(raw) => Some(serde_json::from_str::<Vec<String>>(raw.get()).ok()?),
        None => None,
    };
    let nul_key = routing_keys.iter().flatten().any(|key| key.contains('\0'));
    if valid_until <= valid_from || id.contains('\0') || (nul_key && !dashboard) {
        return None;
    }
    let basis_as_of = text("basis_as_of")
        .filter(|_| dashboard)
        .and_then(|value| parse_basis(&value));
    Some(Instruction {
        id,
        target_kw,
        target_milli,
        valid_from,
        valid_until,
        basis_as_of,
        routing_keys,
    })
}

fn parse_kw(value: &str) -> Option<i64> {
    let (whole, fraction) = value.split_once('.')?;
    let digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
    let leading_zero = whole.len() > 1 && whole.starts_with('0');
    if !(1..=11).contains(&whole.len())
        || fraction.len() != 3
        || leading_zero
        || !digits(whole)
        || !digits(fraction)
    {
        return None;
    }
    Some(whole.parse::<i64>().ok()? * 1000 + fraction.parse::<i64>().ok()?)
}

fn parse_basis(value: &str) -> Option<DateTime<Utc>> {
    let bytes = value.as_bytes();
    let strict = bytes.get(10) == Some(&b'T') && !value.ends_with('z');
    if !strict || bytes.get(17..19)? == b"60" {
        return None;
    }
    let parsed = DateTime::parse_from_rfc3339(value).ok()?;
    Some(parsed.to_utc())
}

fn parse_time(value: &str, dashboard: bool) -> Option<DateTime<Utc>> {
    let bytes = value.as_bytes();
    if !matches!(bytes.get(10)?, b'T' | b't') || bytes.get(17..19)? == b"60" {
        return None;
    }
    let parsed = DateTime::parse_from_rfc3339(value).ok()?;
    if dashboard && parsed.year() == 0 {
        return None;
    }
    let parsed = parsed.to_utc();
    Some(if dashboard {
        parsed.trunc_subsecs(6)
    } else {
        parsed
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn body(changes: Value) -> Vec<u8> {
        let mut fields = json!({
            "instruction_id": "inst-1", "target_reduction_kw": "12.500",
            "valid_from": "2026-11-23T01:00:00Z", "valid_until": "2026-11-23T02:00:00Z",
        });
        for (name, value) in changes.as_object().unwrap() {
            if value == "<remove>" {
                fields.as_object_mut().unwrap().remove(name);
            } else {
                fields[name] = value.clone();
            }
        }
        serde_json::to_vec(&fields).unwrap()
    }

    const ID: [&str; 1] = ["instruction_id"];

    #[test]
    fn accepts_the_contract() {
        let parsed = parse(
            &body(json!({"routing_keys": ["solar-a"], "unknown": 1})),
            &ID,
        )
        .unwrap();
        assert_eq!(
            (parsed.id.as_str(), parsed.target_milli),
            ("inst-1", 12_500)
        );
        assert_eq!(parsed.valid_from.to_rfc3339(), "2026-11-23T01:00:00+00:00");
        assert_eq!(parsed.routing_keys.unwrap(), ["solar-a"]);
        assert_eq!(parse(&body(json!({})), &ID).unwrap().routing_keys, None);
        for changes in [
            json!({"valid_from": "2026-11-23t01:00:00z"}),
            json!({"valid_until": "2026-11-23T11:00:00.123456+09:00"}),
            json!({"instruction_id": ""}),
            json!({"routing_keys": []}),
            json!({"target_reduction_kw": "99999999999.999"}),
            json!({"target_reduction_kw": "0.001"}),
        ] {
            parse(&body(changes.clone()), &ID).unwrap_or_else(|_| panic!("{changes}"));
        }
        let duplicate =
            br#"{"instruction_id":"a","target_reduction_kw":"0.000","target_reduction_kw":"1.000",
            "valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}"#;
        assert_eq!(parse(duplicate, &ID).unwrap().target_kw, "1.000");
    }

    #[test]
    fn rejects_invalid_bodies() {
        for changes in [
            json!({"target_reduction_kw": "0.000"}),
            json!({"target_reduction_kw": "12.50"}),
            json!({"target_reduction_kw": 12.5}),
            json!({"target_reduction_kw": "012.500"}),
            json!({"target_reduction_kw": "100000000000.000"}),
            json!({"target_reduction_kw": "-1.000"}),
            json!({"target_reduction_kw": "+1.000"}),
            json!({"valid_from": "2026-11-23T01:00:00"}),
            json!({"valid_until": "2026-11-23T01:00:00Z"}),
            json!({"valid_until": "2026-11-23T00:00:00Z"}),
            json!({"valid_from": "2026-13-23T01:00:00Z"}),
            json!({"valid_from": "2026-11-23 01:00:00Z"}),
            json!({"valid_from": "2026-11-23T01:00:60Z"}),
            json!({"valid_from": 1}),
            json!({"routing_keys": null}),
            json!({"routing_keys": "solar-a"}),
            json!({"routing_keys": [1]}),
            json!({"routing_keys": ["ok", "bad\0key"]}),
            json!({"instruction_id": 1}),
            json!({"instruction_id": null}),
            json!({"instruction_id": "bad\0id"}),
            json!({"instruction_id": "<remove>"}),
            json!({"target_reduction_kw": "<remove>"}),
            json!({"valid_from": "<remove>"}),
            json!({"valid_until": "<remove>"}),
        ] {
            assert!(parse(&body(changes.clone()), &ID).is_err(), "{changes}");
        }
        let mut trailing = body(json!({}));
        trailing.extend_from_slice(b" {}");
        let mut encoding = body(json!({}));
        encoding[20] = 0xff;
        for body in [&b"[]"[..], b"", b"{}", &trailing, &encoding] {
            assert!(parse(body, &ID).is_err());
        }
    }

    #[test]
    fn selects_the_id_field() {
        let both = ["instruction_id", "command_id"];
        let reversed = ["command_id", "instruction_id"];
        let command = ["command_id"];
        let cases: [(&[&str], Value, Option<&str>); 9] = [
            (&both, json!({}), Some("inst-1")),
            (
                &both,
                json!({"command_id": "cmd-1", "instruction_id": "<remove>"}),
                Some("cmd-1"),
            ),
            (&reversed, json!({"command_id": "cmd-1"}), Some("cmd-1")),
            (&both, json!({"command_id": "cmd-1"}), Some("inst-1")),
            (&command, json!({}), None),
            (&command, json!({"command_id": "cmd-1"}), Some("cmd-1")),
            (&reversed, json!({"command_id": null}), Some("inst-1")),
            (&command, json!({"command_id": 7}), None),
            (&command, json!({"command_id": "bad\0id"}), None),
        ];
        for (fields, changes, want) in cases {
            let parsed = parse(&body(changes.clone()), fields).ok();
            assert_eq!(parsed.map(|parsed| parsed.id).as_deref(), want, "{changes}");
        }
    }

    #[test]
    fn dashboard_follows_pydantic() {
        let parsed = parse_dashboard(&body(json!({"routing_keys": ["bad\0key"]}))).unwrap();
        assert_eq!(parsed.basis_as_of, None);
        for (value, want) in [
            (
                json!("2026-11-23T10:00:00.1234567+09:00"),
                Some("2026-11-23T01:00:00.123456700+00:00"),
            ),
            (json!("2026-11-23 01:00:00Z"), None),
            (json!("2026-11-23T01:00:60Z"), None),
            (json!(7), None),
        ] {
            let body = body(json!({ "basis_as_of": value }));
            let parsed = parse_dashboard(&body).unwrap().basis_as_of;
            assert_eq!(parsed.map(|time| time.to_rfc3339()).as_deref(), want);
            assert_eq!(parse(&body, &ID).unwrap().basis_as_of, None);
        }
        for changes in [
            json!({"valid_from": "0000-11-23T01:00:00Z"}),
            json!({"valid_from": "2026-11-23T01:00:00+24:00"}),
            json!({"valid_from": "2026-11-23T01:00:00+01:60"}),
            json!({"valid_from": "2026-11-23T02:00:00.0000001Z", "valid_until": "2026-11-23T02:00:00.0000009Z"}),
        ] {
            assert!(
                parse_dashboard(&body(changes.clone())).is_err(),
                "{changes}"
            );
        }
    }

    #[test]
    fn formats_kw() {
        for (milli, want) in [
            (1, "0.001"),
            (12_500, "12.500"),
            (99_999_999_999_999, "99999999999.999"),
        ] {
            assert_eq!(format_kw(milli), want);
        }
    }
}

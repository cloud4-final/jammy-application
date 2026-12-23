use std::error::Error;

use chrono::{DateTime, Utc};
use serde::{Serialize, Serializer};
use serde_json::value::RawValue;
use tokio_postgres::types::{FromSql, Json, Timestamp, Type, accepts};

#[derive(Debug, PartialEq)]
pub struct Decimal(String);

fn round_to_milli(negative: bool, whole: &str, fraction: &str) -> String {
    let split = fraction.len().min(3);
    let (kept, rest) = fraction.split_at(split);
    let mut digits = format!("{whole}{kept:0<3}").into_bytes();
    let odd = digits.last().is_some_and(|digit| digit % 2 == 1);
    let beyond = rest.bytes().skip(1).any(|digit| digit != b'0');
    let up = match rest.bytes().next() {
        Some(b'5') => beyond || odd,
        Some(digit) => digit > b'5',
        None => false,
    };
    if up {
        let mut carry = true;
        for digit in digits.iter_mut().rev() {
            if *digit != b'9' {
                *digit += 1;
                carry = false;
                break;
            }
            *digit = b'0';
        }
        if carry {
            digits.insert(0, b'1');
        }
    }
    let digits = String::from_utf8(digits).expect("ascii digits");
    let digits = format!("{:0>4}", digits.trim_start_matches('0'));
    let (whole, milli) = digits.split_at(digits.len() - 3);
    let sign = if negative { "-" } else { "" };
    format!("{sign}{whole}.{milli}")
}

impl<'a> FromSql<'a> for Decimal {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        let words: Vec<u16> = raw
            .as_chunks()
            .0
            .iter()
            .map(|pair| u16::from_be_bytes(*pair))
            .collect();
        let [count, weight, sign, _, groups @ ..] = &words[..] else {
            return Err("truncated numeric".into());
        };
        if groups.len() != usize::from(*count) {
            return Err("invalid numeric length".into());
        }
        match sign {
            0xC000 => return Ok(Self("NaN".into())),
            0xD000 => return Ok(Self("Infinity".into())),
            0xF000 => return Ok(Self("-Infinity".into())),
            _ => {}
        }
        let whole_groups = i32::from(weight.cast_signed()) + 1;
        let end = whole_groups.max(0).max(i32::from(*count));
        let (mut whole, mut fraction) = (String::new(), String::new());
        for position in whole_groups.min(0)..end {
            let group = usize::try_from(position)
                .ok()
                .and_then(|index| groups.get(index))
                .copied()
                .unwrap_or(0);
            let side = if position < whole_groups {
                &mut whole
            } else {
                &mut fraction
            };
            side.push_str(&format!("{group:04}"));
        }
        Ok(Self(round_to_milli(*sign == 0x4000, &whole, &fraction)))
    }

    accepts!(NUMERIC);
}

impl Serialize for Decimal {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

pub struct Time(pub Timestamp<DateTime<Utc>>);

impl<'a> FromSql<'a> for Time {
    fn from_sql(kind: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Timestamp::from_sql(kind, raw).map(Self)
    }

    accepts!(TIMESTAMPTZ);
}

impl Serialize for Time {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let time = match self.0 {
            Timestamp::PosInfinity => return serializer.serialize_i8(1),
            Timestamp::NegInfinity => return serializer.serialize_i8(-1),
            Timestamp::Value(time) => time,
        };
        let format = if time.timestamp_subsec_nanos() == 0 {
            "%Y-%m-%dT%H:%M:%SZ"
        } else {
            "%Y-%m-%dT%H:%M:%S%.6fZ"
        };
        serializer.collect_str(&time.format(format))
    }
}

pub struct Details(Box<RawValue>);

impl<'a> FromSql<'a> for Details {
    fn from_sql(kind: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        let Json(value) = Json::<&RawValue>::from_sql(kind, raw)?;
        let (mut quoted, mut escaped) = (false, false);
        let mut compact = value.get().to_owned();
        compact.retain(|char| {
            if quoted {
                quoted = escaped || char != '"';
                escaped = !escaped && char == '\\';
                return true;
            }
            quoted = char == '"';
            !char.is_ascii_whitespace()
        });
        Ok(Self(RawValue::from_string(compact)?))
    }

    accepts!(JSON, JSONB);
}

impl Serialize for Details {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_half_to_even() {
        for (negative, whole, fraction, want) in [
            (false, "0001", "2345", "1.234"),
            (false, "0001", "2355", "1.236"),
            (false, "0001", "23450001", "1.235"),
            (true, "", "0005", "-0.000"),
            (true, "", "0006", "-0.001"),
            (false, "", "", "0.000"),
            (false, "12", "5000", "12.500"),
            (
                false,
                "00099999999999999999",
                "9999",
                "100000000000000000.000",
            ),
        ] {
            assert_eq!(round_to_milli(negative, whole, fraction), want);
        }
    }

    #[test]
    fn timestamps_and_details_keep_their_presentation() {
        let time = |text: &str| Time(Timestamp::Value(text.parse().unwrap()));
        let json = |time| serde_json::to_string(&time).unwrap();
        assert_eq!(
            json(time("2026-12-08T08:00:00.1+09:00")),
            r#""2026-12-07T23:00:00.100000Z""#
        );
        assert_eq!(
            json(time("2026-12-08T08:00:00+09:00")),
            r#""2026-12-07T23:00:00Z""#
        );
        let raw = br#"{"a b": 1.50, "c": "x \" : y\\", "d": [1, 2]}"#;
        let details = Details::from_sql(&Type::JSON, raw).unwrap();
        assert_eq!(
            serde_json::to_string(&details).unwrap(),
            r#"{"a b":1.50,"c":"x \" : y\\","d":[1,2]}"#
        );
    }
}

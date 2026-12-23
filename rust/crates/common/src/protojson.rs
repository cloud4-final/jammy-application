use std::collections::BTreeMap;
use std::fmt;

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use bytes::Bytes;
use serde::de::{self, Deserialize, Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;

use crate::pb;

pub fn decode(raw: &[u8]) -> Result<pb::EventBatch, serde_json::Error> {
    serde_json::from_slice::<Batch>(raw).map(|batch| batch.0)
}

struct Batch(pb::EventBatch);
struct Event(pb::Event);
struct Attrs(BTreeMap<String, String>);

fn once<'de, A: MapAccess<'de>, T: Deserialize<'de>>(
    map: &mut A,
    seen: &mut u32,
    bit: u32,
    name: &'static str,
) -> Result<Option<T>, A::Error> {
    if *seen & (1 << bit) != 0 {
        return Err(de::Error::duplicate_field(name));
    }
    *seen |= 1 << bit;
    map.next_value::<Option<T>>()
}

struct BatchVisitor;

impl<'de> Visitor<'de> for BatchVisitor {
    type Value = Batch;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an EventBatch object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Batch, A::Error> {
        let mut batch = pb::EventBatch::default();
        let mut seen = 0;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "batchId" | "batch_id" => {
                    batch.batch_id = once(&mut map, &mut seen, 0, "batchId")?.unwrap_or_default();
                }
                "producerId" | "producer_id" => {
                    batch.producer_id =
                        once(&mut map, &mut seen, 1, "producerId")?.unwrap_or_default();
                }
                "events" => {
                    batch.events = once::<_, Vec<Event>>(&mut map, &mut seen, 2, "events")?
                        .unwrap_or_default()
                        .into_iter()
                        .map(|event| event.0)
                        .collect();
                }
                _ => {
                    return Err(de::Error::unknown_field(
                        &key,
                        &["batchId", "producerId", "events"],
                    ));
                }
            }
        }
        Ok(Batch(batch))
    }
}

impl<'de> Deserialize<'de> for Batch {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(BatchVisitor)
    }
}

struct EventVisitor;

impl<'de> Visitor<'de> for EventVisitor {
    type Value = Event;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an Event object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Event, A::Error> {
        let mut event = pb::Event::default();
        let mut seen = 0;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "eventId" | "event_id" => {
                    event.event_id = once(&mut map, &mut seen, 0, "eventId")?.unwrap_or_default();
                }
                "routingKey" | "routing_key" => {
                    event.routing_key =
                        once(&mut map, &mut seen, 1, "routingKey")?.unwrap_or_default();
                }
                "profile" => {
                    event.profile = once(&mut map, &mut seen, 2, "profile")?.unwrap_or_default();
                }
                "schemaVersion" | "schema_version" => {
                    let value = integer(once(&mut map, &mut seen, 3, "schemaVersion")?)?;
                    event.schema_version = u32::try_from(value).map_err(de::Error::custom)?;
                }
                "eventTimeUnixMs" | "event_time_unix_ms" => {
                    let value = integer(once(&mut map, &mut seen, 4, "eventTimeUnixMs")?)?;
                    event.event_time_unix_ms = i64::try_from(value).map_err(de::Error::custom)?;
                }
                "payload" => {
                    let text: Option<String> = once(&mut map, &mut seen, 5, "payload")?;
                    event.payload = base64(&text.unwrap_or_default()).map_err(de::Error::custom)?;
                }
                "attrs" => {
                    event.attrs = once::<_, Attrs>(&mut map, &mut seen, 6, "attrs")?
                        .map(|attrs| attrs.0)
                        .unwrap_or_default();
                }
                _ => return Err(de::Error::custom(format!("unknown field {key}"))),
            }
        }
        Ok(Event(event))
    }
}

impl<'de> Deserialize<'de> for Event {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(EventVisitor)
    }
}

struct AttrsVisitor;

impl<'de> Visitor<'de> for AttrsVisitor {
    type Value = Attrs;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a string map")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Attrs, A::Error> {
        let mut attrs = BTreeMap::new();
        while let Some((key, value)) = map.next_entry::<String, String>()? {
            if attrs.insert(key, value).is_some() {
                return Err(de::Error::custom("duplicate map key"));
            }
        }
        Ok(Attrs(attrs))
    }
}

impl<'de> Deserialize<'de> for Attrs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(AttrsVisitor)
    }
}

fn integer<E: de::Error>(raw: Option<Box<RawValue>>) -> Result<i128, E> {
    let Some(raw) = raw else { return Ok(0) };
    let text = raw.get();
    let unquoted: String;
    let number = if text.starts_with('"') {
        unquoted = serde_json::from_str(text).map_err(E::custom)?;
        serde_json::from_str::<&RawValue>(&unquoted).map_err(E::custom)?;
        if unquoted.trim() != unquoted {
            return Err(E::custom("invalid integer"));
        }
        unquoted.as_str()
    } else {
        text
    };
    exact_integer(number).ok_or_else(|| E::custom("invalid integer"))
}

fn exact_integer(text: &str) -> Option<i128> {
    let (negative, text) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (text, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if !whole
        .bytes()
        .chain(fraction.bytes())
        .all(|b| b.is_ascii_digit())
        || whole.is_empty()
    {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_end_matches('0');
    if significant.is_empty() {
        return Some(0);
    }
    let dropped = (digits.len() - significant.len()) as i64;
    let scale = exponent
        .checked_sub(fraction.len() as i64)?
        .checked_add(dropped)?;
    if !(0..=20).contains(&scale) {
        return None;
    }
    let value = significant.trim_start_matches('0').parse::<i128>().ok()?;
    let value = value.checked_mul(10i128.pow(scale as u32))?;
    Some(if negative { -value } else { value })
}

fn base64(text: &str) -> Result<Bytes, base64::DecodeError> {
    let url = text.contains(['-', '_']);
    let engine = match (url, text.len().is_multiple_of(4)) {
        (false, true) => &STANDARD,
        (false, false) => &STANDARD_NO_PAD,
        (true, true) => &URL_SAFE,
        (true, false) => &URL_SAFE_NO_PAD,
    };
    engine.decode(text).map(Bytes::from)
}

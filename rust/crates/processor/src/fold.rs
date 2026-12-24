use std::collections::BTreeMap;

use chrono::{DateTime, DurationRound, TimeDelta, Utc};

#[derive(Clone, Debug, PartialEq)]
pub struct Event {
    pub profile: String,
    pub routing_key: String,
    pub time: DateTime<Utc>,
    pub value: f64,
    pub soc_pct: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key<'a> {
    pub profile: &'a str,
    pub routing_key: &'a str,
    pub minute: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Bucket {
    pub count: i64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

pub fn fold<'a>(events: impl IntoIterator<Item = &'a Event>) -> BTreeMap<Key<'a>, Bucket> {
    let mut buckets = BTreeMap::new();
    for event in events {
        let key = Key {
            profile: &event.profile,
            routing_key: &event.routing_key,
            minute: event
                .time
                .duration_trunc(TimeDelta::minutes(1))
                .unwrap_or(event.time),
        };
        let bucket = buckets.entry(key).or_insert(Bucket {
            count: 0,
            sum: 0.0,
            min: event.value,
            max: event.value,
        });
        bucket.count += 1;
        bucket.sum += event.value;
        bucket.min = bucket.min.min(event.value);
        bucket.max = bucket.max.max(event.value);
    }
    buckets
}

pub fn over_capacity(profile: &str, value: f64, capacity: f64) -> bool {
    let milli = |kilowatts: f64| (kilowatts * 1000.0).round() as i64;
    profile == "solar" && milli(value) * 10 > milli(capacity) * 11
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folds_by_profile_key_and_minute() {
        let at = |seconds: i64| DateTime::from_timestamp(seconds, 0).unwrap();
        let event = |seconds, value| Event {
            profile: "solar".into(),
            routing_key: "panel".into(),
            time: at(seconds),
            value,
            soc_pct: None,
        };
        let events = [event(61, 7.0), event(119, -3.0), event(120, 5.0)];
        let buckets: Vec<_> = fold(&events).into_iter().collect();
        assert_eq!(buckets.len(), 2);
        assert_eq!(
            (buckets[0].0.minute, buckets[1].0.minute),
            (at(60), at(120))
        );
        assert_eq!(
            buckets[0].1,
            Bucket {
                count: 2,
                sum: 4.0,
                min: -3.0,
                max: 7.0
            }
        );
    }

    #[test]
    fn capacity_threshold_matches_go() {
        assert!(over_capacity("solar", 111.0, 100.0));
        assert!(!over_capacity("solar", 110.0001, 100.0));
        assert!(over_capacity("solar", 110.001, 100.0));
        assert!(!over_capacity("solar", 109.0, 100.0));
        assert!(!over_capacity("synth-small", 111.0, 100.0));
    }
}

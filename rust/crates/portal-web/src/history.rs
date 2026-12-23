use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;

pub const DEFAULT_MINUTES: i64 = 30;
pub const MAX_MINUTES: i64 = 60;
const TTL: TimeDelta = TimeDelta::minutes(MAX_MINUTES + 1);
const MIN_CAPACITY: usize = 2048;

#[derive(Serialize)]
pub struct Point {
    pub minute: String,
    pub total_kw: f64,
}

#[derive(Serialize)]
pub struct History<'a> {
    pub tenant_id: &'a str,
    pub points: Vec<&'a Point>,
    pub missing: usize,
}

type Entry = (Arc<Point>, DateTime<Utc>);

pub struct Cache {
    capacity: usize,
    entries: Mutex<HashMap<String, Entry>>,
}

impl Cache {
    pub fn new(accounts: usize) -> Self {
        Self {
            capacity: MIN_CAPACITY.max(accounts * (MAX_MINUTES as usize + 1)),
            entries: Mutex::default(),
        }
    }

    pub fn get(&self, key: &str, now: DateTime<Utc>) -> Option<Arc<Point>> {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let (point, expires) = entries.get(key)?;
        if now < *expires {
            return Some(point.clone());
        }
        entries.remove(key);
        None
    }

    pub fn put(&self, key: String, now: DateTime<Utc>, point: &Arc<Point>) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if entries.len() >= self.capacity {
            entries.retain(|_, (_, expires)| now < *expires);
        }
        if entries.len() < self.capacity {
            entries.insert(key, (point.clone(), now + TTL));
        }
    }
}

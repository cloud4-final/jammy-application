use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use chrono::{DateTime, DurationRound, NaiveDateTime, TimeDelta, Utc};
use jammy_s3::{Objects, normalize_prefix};
use serde::{Deserialize, Serialize};

use crate::classify::caused_by;
use crate::force::Closure;
use crate::instruments::Instruments;
use crate::manifest::{
    Conflict, Manifest, Ref, manifest_key, parse_stamp, put_json_once, read_json, stamp,
};

const EVICT_IDLE: Duration = Duration::from_secs(10 * 60);
const HOUR: TimeDelta = TimeDelta::hours(1);

pub fn eligible(
    hour: DateTime<Utc>,
    watermark: DateTime<Utc>,
    lateness: TimeDelta,
    direct: bool,
) -> bool {
    if direct {
        let hours =
            lateness.num_hours() + i64::from(lateness > TimeDelta::hours(lateness.num_hours()));
        return watermark >= hour + HOUR + TimeDelta::hours(hours);
    }
    watermark > hour + HOUR + lateness
}

pub fn hour_prefix(key_prefix: &str, profile: &str, time: DateTime<Utc>) -> String {
    format!(
        "{}raw/profile={profile}/{}/",
        normalize_prefix(key_prefix),
        time.format("dt=%Y-%m-%d/hour=%H")
    )
}

pub fn late_prefix(key_prefix: &str, prefix: &str) -> String {
    let normalized = normalize_prefix(key_prefix);
    let relative = prefix.strip_prefix(&normalized).unwrap_or(prefix);
    format!(
        "{normalized}raw-late/{}",
        relative.strip_prefix("raw/").unwrap_or(relative)
    )
}

pub fn split(key: &str) -> Option<(&str, &str)> {
    key.rfind('/').map(|index| key.split_at(index + 1))
}

fn numbered(stem: &str) -> Option<(&str, &str, &str)> {
    let digits = |value: &str| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit());
    let (rest, last) = stem.rsplit_once('-')?;
    let (owner, first) = rest.rsplit_once('-')?;
    (!owner.is_empty() && digits(first) && digits(last)).then_some((owner, first, last))
}

pub fn manifest_owner(name: &str) -> Option<&str> {
    let stem = name.strip_suffix(".manifest.json")?;
    match numbered(stem) {
        Some((owner, _, _)) => Some(owner),
        None => name.starts_with("db-").then_some("db"),
    }
}

pub fn object_bounds<'a>(object: &'a str, prefix: &str) -> Option<(&'a str, u64, u64)> {
    let stem = object.strip_prefix(prefix)?.strip_suffix(".parquet")?;
    let (owner, first, last) = numbered(stem)?;
    Some((owner, first.parse().ok()?, last.parse().ok()?))
}

fn parquet_key(manifest: &str) -> String {
    format!(
        "{}.parquet",
        manifest.strip_suffix(".manifest.json").unwrap_or(manifest)
    )
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct HourKey {
    prefix: String,
    owner: String,
}

impl HourKey {
    fn seal(&self) -> String {
        format!("{}_SEALED-{}.json", self.prefix, self.owner)
    }
}

struct Hour {
    time: DateTime<Utc>,
    files: BTreeMap<String, Ref>,
    sealed: bool,
    cold: bool,
    used: Option<Instant>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Document {
    pub files: Vec<String>,
    pub rows: i64,
    pub watermark: String,
    pub sealed_at: String,
    #[serde(skip_serializing_if = "Option::is_none", skip_deserializing)]
    pub closure: Option<Closure>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_closure: Option<OwnerClosure>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct OwnerClosure {
    pub version: i64,
    pub owner: String,
    pub receive_grace_floor: String,
    pub lateness_ms: i64,
    pub grace_ms: i64,
    pub archived_through_by_stream: BTreeMap<String, String>,
}

type Include = Box<dyn Fn(&Manifest) -> bool + Send + Sync>;

pub struct Progress<'a> {
    pub settled: Option<&'a HashMap<String, DateTime<Utc>>>,
    pub received: &'a HashMap<String, DateTime<Utc>>,
    pub since: Option<DateTime<Utc>>,
    pub lateness: TimeDelta,
    pub grace: TimeDelta,
}

pub struct Index {
    store: Arc<dyn Objects>,
    key_prefix: String,
    instruments: Instruments,
    include: Include,
    hours: BTreeMap<HourKey, Hour>,
    refs: HashMap<String, Ref>,
    manifests: HashMap<String, BTreeMap<String, Manifest>>,
    orphans: BTreeMap<String, BTreeSet<String>>,
    watermarks: HashMap<String, DateTime<Utc>>,
    streams: HashMap<String, BTreeSet<String>>,
}

impl Index {
    pub async fn load(
        store: Arc<dyn Objects>,
        key_prefix: &str,
        instruments: Instruments,
        include: Include,
    ) -> Result<Self> {
        let key_prefix = normalize_prefix(key_prefix);
        let raw = store.list(&format!("{key_prefix}raw/")).await?;
        let late = store.list(&format!("{key_prefix}raw-late/")).await?;
        let mut index = Self {
            store,
            key_prefix,
            instruments,
            include,
            hours: BTreeMap::new(),
            refs: HashMap::new(),
            manifests: HashMap::new(),
            orphans: BTreeMap::new(),
            watermarks: HashMap::new(),
            streams: HashMap::new(),
        };
        let newest = index.mark_sealed(&raw)?;
        let listed: HashSet<&str> = raw.iter().chain(&late).map(String::as_str).collect();
        for key in raw.iter().chain(&late) {
            let Some((folder, name)) = split(key) else {
                continue;
            };
            if name.ends_with(".parquet") && !listed.contains(manifest_key(key).as_str()) {
                index
                    .orphans
                    .entry(folder.to_owned())
                    .or_default()
                    .insert(key.clone());
            } else if name.ends_with(".manifest.json") {
                let object = parquet_key(key);
                if !listed.contains(object.as_str()) || index.is_cold(folder, name) {
                    continue;
                }
                index.load_manifest(key, name, object).await?;
            }
        }
        index.restore_watermarks(newest).await?;
        Ok(index)
    }

    fn mark_sealed(&mut self, keys: &[String]) -> Result<BTreeMap<String, HourKey>> {
        let mut newest: BTreeMap<String, HourKey> = BTreeMap::new();
        for key in keys {
            let Some((folder, name)) = split(key) else {
                continue;
            };
            let Some(owner) = name
                .strip_prefix("_SEALED-")
                .and_then(|name| name.strip_suffix(".json"))
            else {
                continue;
            };
            let hour = self.hour(folder, owner)?;
            (hour.sealed, hour.cold) = (true, true);
            let time = hour.time;
            let later = newest
                .get(owner)
                .is_none_or(|last| time > self.hours[last].time);
            if later {
                let key = HourKey {
                    prefix: folder.to_owned(),
                    owner: owner.to_owned(),
                };
                newest.insert(owner.to_owned(), key);
            }
        }
        Ok(newest)
    }

    fn is_cold(&self, folder: &str, name: &str) -> bool {
        manifest_owner(name).is_some_and(|owner| {
            let key = HourKey {
                prefix: self.raw_folder(folder),
                owner: owner.to_owned(),
            };
            self.hours.get(&key).is_some_and(|hour| hour.cold)
        })
    }

    async fn load_manifest(&mut self, key: &str, name: &str, object: String) -> Result<()> {
        let manifest: Manifest = read_json(&*self.store, key).await?;
        if !(self.include)(&manifest) {
            return Ok(());
        }
        let mut owner = "db".to_owned();
        if manifest.source == "jetstream" {
            let (Some(first), Some(last)) = (manifest.first_seq, manifest.last_seq) else {
                bail!("invalid JetStream manifest bounds");
            };
            let suffix = format!("-{first}-{last}.manifest.json");
            name.strip_suffix(&suffix)
                .unwrap_or(name)
                .clone_into(&mut owner);
        }
        let reference = Ref {
            key: object,
            rows: manifest.rows,
            sha256: manifest.sha256.clone(),
        };
        self.record(reference, manifest, &owner)
    }

    async fn restore_watermarks(&mut self, newest: BTreeMap<String, HourKey>) -> Result<()> {
        for (owner, key) in newest {
            let key = key.seal();
            let data = jammy_s3::read_all(&*self.store, &key).await?;
            let watermark = serde_json::from_slice::<Document>(&data)
                .map_err(anyhow::Error::from)
                .and_then(|document| parse_stamp(&document.watermark));
            match watermark {
                Ok(watermark) => self.advance(&owner, watermark),
                Err(error) => tracing::warn!(
                    key,
                    error = format!("{error:#}"),
                    "Seal watermark unreadable; skipped"
                ),
            }
        }
        Ok(())
    }

    fn advance(&mut self, owner: &str, time: DateTime<Utc>) {
        let watermark = self.watermarks.entry(owner.to_owned()).or_insert(time);
        *watermark = time.max(*watermark);
    }

    fn raw_folder(&self, folder: &str) -> String {
        match folder
            .strip_prefix(&self.key_prefix)
            .and_then(|relative| relative.strip_prefix("raw-late/"))
        {
            Some(relative) => format!("{}raw/{relative}", self.key_prefix),
            None => folder.to_owned(),
        }
    }

    fn hour(&mut self, prefix: &str, owner: &str) -> Result<&mut Hour> {
        let key = HourKey {
            prefix: prefix.to_owned(),
            owner: owner.to_owned(),
        };
        if !self.hours.contains_key(&key) {
            let relative = prefix.strip_prefix(&self.key_prefix).unwrap_or(prefix);
            let parts: Vec<_> = relative.trim_end_matches('/').split('/').collect();
            let ["raw", _, date, hour] = parts[..] else {
                bail!("invalid archive prefix");
            };
            let time = NaiveDateTime::parse_from_str(
                &format!("{date}/{hour}:00"),
                "dt=%Y-%m-%d/hour=%H:%M",
            )?
            .and_utc();
            self.hours.insert(
                key.clone(),
                Hour {
                    time,
                    files: BTreeMap::new(),
                    sealed: false,
                    cold: false,
                    used: None,
                },
            );
        }
        Ok(self.hours.get_mut(&key).expect("hour was inserted"))
    }

    pub fn target_prefix(&self, prefix: &str, owner: &str) -> String {
        let key = HourKey {
            prefix: prefix.to_owned(),
            owner: owner.to_owned(),
        };
        if self.hours.get(&key).is_some_and(|hour| hour.sealed) {
            late_prefix(&self.key_prefix, prefix)
        } else {
            prefix.to_owned()
        }
    }

    pub fn target(&self, key: &str, owner: &str) -> String {
        match split(key) {
            Some((prefix, name)) if !self.refs.contains_key(key) => {
                self.target_prefix(prefix, owner) + name
            }
            _ => key.to_owned(),
        }
    }

    pub fn known(&self, prefix: &str, object: &str) -> bool {
        self.manifests
            .get(prefix)
            .is_some_and(|files| files.contains_key(object))
            || self
                .orphans
                .get(prefix)
                .is_some_and(|files| files.contains(object))
    }

    pub fn manifests(&self, prefix: &str) -> impl Iterator<Item = (&String, &Manifest)> {
        self.manifests.get(prefix).into_iter().flatten()
    }

    pub fn orphans(&self, prefix: &str) -> Vec<String> {
        self.orphans
            .get(prefix)
            .into_iter()
            .flatten()
            .cloned()
            .collect()
    }

    pub fn orphan_prefixes(&self) -> Vec<String> {
        self.orphans.keys().cloned().collect()
    }

    pub fn late(&self, prefix: &str) -> String {
        late_prefix(&self.key_prefix, prefix)
    }

    pub fn record(&mut self, reference: Ref, manifest: Manifest, owner: &str) -> Result<()> {
        self.advance(owner, parse_stamp(&manifest.max_event_time)?);
        let (prefix, _) =
            split(&reference.key).ok_or_else(|| anyhow!("invalid archive object key"))?;
        let prefix = prefix.to_owned();
        self.refs.insert(reference.key.clone(), reference.clone());
        if manifest.source == "jetstream" {
            if let Some(stream) = &manifest.stream {
                self.streams
                    .entry(owner.to_owned())
                    .or_default()
                    .insert(stream.clone());
            }
            if let Some(orphans) = self.orphans.get_mut(&prefix) {
                orphans.remove(&reference.key);
            }
            self.manifests
                .entry(prefix.clone())
                .or_default()
                .insert(reference.key.clone(), manifest);
        }
        let relative = reference
            .key
            .strip_prefix(&self.key_prefix)
            .unwrap_or(&reference.key);
        if relative.starts_with("raw/") {
            let hour = self.hour(&prefix, owner)?;
            if !hour.sealed {
                hour.files.insert(reference.key.clone(), reference);
            }
        }
        Ok(())
    }

    pub async fn warm(&mut self, prefix: &str, owner: &str) -> Result<()> {
        let key = HourKey {
            prefix: prefix.to_owned(),
            owner: owner.to_owned(),
        };
        let Some(hour) = self.hours.get(&key) else {
            return Ok(());
        };
        if hour.cold {
            self.reload(&key).await?;
        }
        let hour = self.hours.get_mut(&key).expect("hour is kept");
        hour.cold = false;
        hour.used = Some(Instant::now());
        Ok(())
    }

    async fn reload(&mut self, key: &HourKey) -> Result<()> {
        for prefix in [key.prefix.clone(), self.late(&key.prefix)] {
            let keys = self.store.list(&prefix).await?;
            let listed: HashSet<&str> = keys.iter().map(String::as_str).collect();
            for stored in &keys {
                let Some((folder, name)) = split(stored) else {
                    continue;
                };
                let object = parquet_key(stored);
                if folder != prefix
                    || manifest_owner(name) != Some(&key.owner)
                    || !listed.contains(object.as_str())
                {
                    continue;
                }
                let manifest: Manifest = read_json(&*self.store, stored).await?;
                if !(self.include)(&manifest) {
                    continue;
                }
                let reference = Ref {
                    key: object,
                    rows: manifest.rows,
                    sha256: manifest.sha256.clone(),
                };
                self.record(reference, manifest, &key.owner)?;
            }
        }
        Ok(())
    }

    fn evict(&mut self, key: &HourKey) {
        let late = self.late(&key.prefix);
        let owned = |file: &str| {
            let manifest = manifest_key(file);
            split(&manifest).is_some_and(|(folder, name)| {
                manifest_owner(name) == Some(&key.owner) && (folder == key.prefix || folder == late)
            })
        };
        if let Some(hour) = self.hours.get_mut(key) {
            for file in std::mem::take(&mut hour.files).into_keys() {
                self.refs.remove(&file);
                if let Some(files) = self.manifests.get_mut(&key.prefix) {
                    files.remove(&file);
                }
            }
            hour.cold = true;
        }
        for prefix in [&key.prefix, &late] {
            if let Some(files) = self.manifests.get_mut(prefix) {
                files.retain(|file, _| !owned(file));
                if files.is_empty() {
                    self.manifests.remove(prefix);
                }
            }
        }
        self.refs.retain(|file, _| !owned(file));
    }

    pub async fn flush(
        &mut self,
        owner: &str,
        direct: Option<DateTime<Utc>>,
        lateness: TimeDelta,
    ) -> Result<()> {
        let watermark = direct.or_else(|| self.watermarks.get(owner).copied());
        if let Some(watermark) = watermark {
            let due: Vec<_> = self
                .hours
                .iter()
                .filter(|(key, hour)| {
                    key.owner == owner
                        && !hour.sealed
                        && !hour.files.is_empty()
                        && eligible(hour.time, watermark, lateness, direct.is_some())
                })
                .map(|(key, _)| key.clone())
                .collect();
            for key in due {
                self.seal(&key, watermark, "Hour sealed", None).await?;
            }
        }
        let idle: Vec<_> = self
            .hours
            .iter()
            .filter(|(key, hour)| {
                key.owner == owner
                    && hour.sealed
                    && !hour.cold
                    && hour.used.is_none_or(|used| used.elapsed() > EVICT_IDLE)
            })
            .map(|(key, _)| key.clone())
            .collect();
        for key in idle {
            self.evict(&key);
        }
        Ok(())
    }

    async fn seal(
        &mut self,
        key: &HourKey,
        watermark: DateTime<Utc>,
        message: &str,
        owner_closure: Option<OwnerClosure>,
    ) -> Result<()> {
        let hour = &self.hours[key];
        let files: Vec<_> = hour.files.keys().cloned().collect();
        let rows = hour.files.values().map(|file| file.rows).sum();
        let mut document = Document {
            files: files.clone(),
            rows,
            watermark: stamp(watermark),
            sealed_at: stamp(Utc::now()),
            closure: None,
            owner_closure,
        };
        let seal = key.seal();
        let written = put_json_once(&*self.store, &seal, &mut document, |existing, wanted| {
            existing.rows == wanted.rows
                && existing.watermark == wanted.watermark
                && existing.files == wanted.files
        })
        .await;
        let result = match written {
            Ok(_) => {
                tracing::info!(key = seal, files = files.len(), rows, "{message}");
                "ok"
            }
            Err(error) if caused_by::<Conflict>(&error) => {
                let existing: Option<Document> = read_json(&*self.store, &seal).await.ok();
                let missing: Vec<_> = existing.map_or_else(Vec::new, |existing| {
                    files
                        .iter()
                        .filter(|file| !existing.files.contains(file))
                        .collect()
                });
                tracing::error!(
                    key = seal,
                    missing_files = ?missing,
                    "Seal manifest conflict; existing seal kept"
                );
                self.instruments
                    .seal_conflicts
                    .with_label_values(&[&key.owner])
                    .inc();
                "conflict"
            }
            Err(error) => {
                self.instruments.seal("error");
                return Err(error);
            }
        };
        self.instruments.seal(result);
        self.hours.get_mut(key).expect("hour is kept").sealed = true;
        self.evict(key);
        Ok(())
    }

    fn reached(
        &self,
        owner: &str,
        settled: &HashMap<String, DateTime<Utc>>,
    ) -> Option<DateTime<Utc>> {
        self.streams
            .get(owner)?
            .iter()
            .map(|stream| settled.get(stream).copied())
            .collect::<Option<Vec<_>>>()?
            .into_iter()
            .min()
    }

    pub async fn seal_stale<G>(
        &mut self,
        progress: &Progress<'_>,
        claim: impl Fn(&str) -> Option<G>,
    ) -> Result<()> {
        let Some(settled) = progress.settled else {
            return Ok(());
        };
        let open: Vec<_> = self
            .hours
            .iter()
            .filter(|(_, hour)| !hour.sealed && !hour.files.is_empty())
            .map(|(key, hour)| (key.clone(), hour.time))
            .collect();
        for (key, time) in open {
            let Some(reached) = self.reached(&key.owner, settled) else {
                continue;
            };
            let last = progress
                .received
                .get(&key.owner)
                .copied()
                .max(progress.since);
            let silent = Some(reached - progress.lateness - progress.grace);
            let stale =
                |index: &Self| index.watermarks.get(&key.owner).copied() < silent && last < silent;
            if !stale(self) || !eligible(time, reached - progress.grace, progress.lateness, false) {
                continue;
            }
            let Some(_claim) = claim(&key.owner) else {
                continue;
            };
            self.reload(&key).await?;
            if !stale(self) {
                continue;
            }
            let Some(watermark) = self.watermarks.get(&key.owner).copied() else {
                continue;
            };
            let site_a = key.prefix.starts_with("jammy-a/raw/")
                || key.prefix.starts_with("jammy-meter/jammy-a/raw/");
            let mut closure = None;
            if watermark < time + HOUR && site_a {
                let Some(through) = self.archived_through(&key.owner, settled, reached) else {
                    continue;
                };
                closure = Some(OwnerClosure {
                    version: 1,
                    owner: key.owner.clone(),
                    receive_grace_floor: last.map(stamp).unwrap_or_default(),
                    lateness_ms: progress.lateness.num_milliseconds(),
                    grace_ms: progress.grace.num_milliseconds(),
                    archived_through_by_stream: through,
                });
            }
            self.seal(&key, watermark, "Stale owner hour sealed", closure)
                .await?;
        }
        Ok(())
    }

    fn archived_through(
        &self,
        owner: &str,
        settled: &HashMap<String, DateTime<Utc>>,
        reached: DateTime<Utc>,
    ) -> Option<BTreeMap<String, String>> {
        self.streams
            .get(owner)?
            .iter()
            .map(|stream| {
                let at = *settled.get(stream)?;
                let site_stream = matches!(stream.as_str(), "raw-a1" | "raw-a2");
                (site_stream && at >= reached).then(|| (stream.clone(), stamp(at)))
            })
            .collect()
    }
}

pub fn whole_hour(time: DateTime<Utc>) -> bool {
    time.duration_trunc(HOUR).is_ok_and(|hour| hour == time)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eligibility() {
        let hour = DateTime::UNIX_EPOCH;
        let lateness = TimeDelta::minutes(10);
        let end = hour + HOUR + lateness;
        assert!(!eligible(hour, end, lateness, false));
        assert!(eligible(
            hour,
            end + TimeDelta::milliseconds(1),
            lateness,
            false
        ));
        assert!(!eligible(hour, hour + HOUR, lateness, true));
        assert!(eligible(hour, hour + HOUR * 2, lateness, true));
        assert!(eligible(hour, hour + HOUR, TimeDelta::zero(), true));
    }

    #[test]
    fn owners_and_bounds() {
        assert_eq!(manifest_owner("in-a1-3-9.manifest.json"), Some("in-a1"));
        assert_eq!(
            manifest_owner("db-raw_events_2026112312.manifest.json"),
            Some("db")
        );
        assert_eq!(manifest_owner("_SEALED-a1.json"), None);
        assert_eq!(object_bounds("p/a1-3-9.parquet", "p/"), Some(("a1", 3, 9)));
        assert_eq!(object_bounds("p/a1-x-9.parquet", "p/"), None);
        assert_eq!(
            late_prefix("site", "site/raw/profile=a/dt=1/hour=2/"),
            "site/raw-late/profile=a/dt=1/hour=2/"
        );
    }
}

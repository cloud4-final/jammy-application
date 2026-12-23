use std::io::Read;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail, ensure};
use bytes::Bytes;
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use jammy_common::problem::go_json;
use jammy_s3::{Bucket, Objects, normalize_prefix, read_all};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::index::{Document, hour_prefix, late_prefix, manifest_owner, whole_hour};
use crate::manifest::{Conflict, Manifest, Ref, digest, manifest_key, read_json, stamp};
use crate::settings::Settings;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Evidence {
    pub failback_id: String,
    pub lease_epoch: i64,
    pub ingest_gone_at: String,
    pub stream: String,
    pub stream_last_seq: u64,
    pub first_seq: u64,
    pub final_seq: u64,
    pub rows: i64,
    pub event_ids_sha256: String,
}

impl Evidence {
    fn validate(&self) -> Result<()> {
        DateTime::parse_from_rfc3339(&self.ingest_gone_at)
            .context("invalid evidence ingest_gone_at")?;
        ensure!(
            !self.failback_id.is_empty()
                && self.lease_epoch > 0
                && !self.stream.is_empty()
                && self.first_seq > 0
                && self.final_seq >= self.first_seq
                && self.stream_last_seq >= self.final_seq
                && self.rows > 0
                && !self.event_ids_sha256.is_empty(),
            "incomplete or inconsistent evidence"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Closure {
    pub reason: String,
    #[serde(flatten)]
    pub evidence: Evidence,
    pub verified_files: Vec<Ref>,
}

#[derive(Clone, Debug)]
pub struct Request {
    pub profile: String,
    pub owner: String,
    pub hour: DateTime<Utc>,
    pub key_prefix: String,
    pub evidence: Evidence,
}

#[derive(Debug, Default, Serialize)]
pub struct Sealed {
    pub key: String,
    pub created: bool,
    pub files: usize,
    pub rows: i64,
    pub watermark: String,
}

#[derive(Default)]
struct Verified {
    files: Vec<Ref>,
    ids: Vec<Vec<u8>>,
    first: Option<u64>,
    last: u64,
    newest: i64,
}

fn owned(folder: &str, key: &str, owner: &str) -> bool {
    let name = key.strip_prefix(folder).unwrap_or(key);
    let name = if name.ends_with(".parquet") {
        manifest_key(name)
    } else {
        name.to_owned()
    };
    manifest_owner(&name) == Some(owner)
}

fn check_rows(data: Vec<u8>, file: &str, request: &Request, all: &mut Verified) -> Result<i64> {
    let reader =
        SerializedFileReader::new(Bytes::from(data)).with_context(|| format!("read {file}"))?;
    let mut count = 0;
    for row in reader.get_row_iter(None)? {
        let row = row.with_context(|| format!("read {file}"))?;
        let time = row.get_timestamp_millis(4)?;
        let inside = row.get_string(6)? == &request.owner
            && row.get_string(2)? == &request.profile
            && DateTime::from_timestamp_millis(time)
                .and_then(|time| time.duration_trunc(TimeDelta::hours(1)).ok())
                == Some(request.hour);
        ensure!(inside, "parquet row outside owner, profile or hour: {file}");
        all.ids.push(row.get_string(0)?.clone().into_bytes());
        all.newest = all.newest.max(time);
        count += 1;
    }
    Ok(count)
}

async fn verify(
    store: &dyn Objects,
    request: &Request,
    prefix: &str,
    keys: &[String],
) -> Result<Verified> {
    let mut all = Verified::default();
    let has = |key: &String| keys.binary_search(key).is_ok();
    for key in keys.iter().filter(|key| owned(prefix, key, &request.owner)) {
        if key.ends_with(".parquet") {
            ensure!(has(&manifest_key(key)), "parquet without manifest: {key}");
            continue;
        }
        let stem = key.strip_suffix(".manifest.json").unwrap_or(key);
        let file = format!("{stem}.parquet");
        ensure!(has(&file), "manifest without Parquet: {key}");
        let manifest: Manifest = read_json(store, key)
            .await
            .with_context(|| format!("read manifest {key}"))?;
        ensure!(
            manifest.source == "jetstream"
                && manifest.stream.as_ref() == Some(&request.evidence.stream),
            "manifest stream differs from evidence: {key}"
        );
        let bounds = manifest.first_seq.zip(manifest.last_seq);
        let Some((first, last)) = bounds.filter(|(first, last)| {
            file == format!("{prefix}{}-{first}-{last}.parquet", request.owner)
        }) else {
            bail!("manifest sequence bounds differ from file name: {key}");
        };
        let data = read_all(store, &file).await?;
        ensure!(
            digest(&data) == manifest.sha256,
            "parquet hash differs from manifest: {file}"
        );
        let rows = check_rows(data, &file, request, &mut all)?;
        ensure!(
            rows == manifest.rows,
            "parquet rows {rows} differ from manifest rows {}: {file}",
            manifest.rows
        );
        all.first = Some(all.first.map_or(first, |lowest| lowest.min(first)));
        all.last = all.last.max(last);
        all.files.push(Ref {
            key: file,
            rows,
            sha256: manifest.sha256,
        });
    }
    Ok(all)
}

pub async fn force(store: &dyn Objects, request: &Request) -> Result<Sealed> {
    let evidence = &request.evidence;
    evidence.validate()?;
    ensure!(
        !request.profile.is_empty() && !request.owner.is_empty() && whole_hour(request.hour),
        "profile, owner and a whole hour are required"
    );
    let prefix = hour_prefix(&request.key_prefix, &request.profile, request.hour);
    let mut keys = store.list(&prefix).await?;
    keys.sort();
    let mut all = verify(store, request, &prefix, &keys).await?;
    let Some(first) = all.first else {
        bail!("no files for owner {} under {prefix}", request.owner);
    };
    ensure!(
        (first, all.last) == (evidence.first_seq, evidence.final_seq),
        "stored sequence {first}-{} differs from evidence {}-{}",
        all.last,
        evidence.first_seq,
        evidence.final_seq
    );
    ensure!(
        all.ids.len() as i64 == evidence.rows,
        "stored rows {} differ from evidence rows {}",
        all.ids.len(),
        evidence.rows
    );
    all.ids.sort();
    let mut lines = all.ids.join(&b'\n');
    lines.push(b'\n');
    let hash = digest(&lines);
    ensure!(
        hash == evidence.event_ids_sha256,
        "stored event ID digest {hash} differs from evidence"
    );
    let newest = DateTime::from_timestamp_millis(all.newest)
        .ok_or_else(|| anyhow!("event time out of range"))?;
    let document = Document {
        files: all.files.iter().map(|file| file.key.clone()).collect(),
        rows: evidence.rows,
        watermark: stamp(newest),
        sealed_at: stamp(Utc::now()),
        closure: Some(Closure {
            reason: "ingest_stopped".to_owned(),
            evidence: evidence.clone(),
            verified_files: all.files,
        }),
        owner_closure: None,
    };
    let mut result = Sealed {
        key: format!("{prefix}_SEALED-{}.json", request.owner),
        created: false,
        files: document.files.len(),
        rows: document.rows,
        watermark: document.watermark.clone(),
    };
    if !store.exists(&result.key).await? {
        let late = late_prefix(&normalize_prefix(&request.key_prefix), &prefix);
        for key in store.list(&late).await? {
            ensure!(
                !owned(&late, &key, &request.owner),
                "unsealed hour has a raw-late file: {key}"
            );
        }
        let data = go_json(&document).into_bytes().into();
        result.created = store.put_if_absent(&result.key, data).await?;
        if result.created {
            return Ok(result);
        }
    }
    let mut existing: Value = read_json(store, &result.key).await?;
    let wanted = serde_json::to_value(&document)?;
    if let Some(sealed_at) = existing.get_mut("sealed_at") {
        *sealed_at = wanted["sealed_at"].clone();
    }
    if existing != wanted {
        return Err(Conflict(result.key).into());
    }
    Ok(result)
}

const USAGE: &str = "usage: archiver seal -profile P -owner ID -hour RFC3339 -evidence FILE";

pub fn parse(arguments: &[String]) -> Result<Request> {
    let (mut profile, mut owner, mut hour, mut evidence) = Default::default();
    let mut rest = arguments.iter();
    while let Some(argument) = rest.next() {
        let name = argument
            .strip_prefix("--")
            .or_else(|| argument.strip_prefix('-'))
            .ok_or_else(|| anyhow!(USAGE))?;
        let (name, value) = match name.split_once('=') {
            Some((name, value)) => (name, value.to_owned()),
            None => (name, rest.next().cloned().ok_or_else(|| anyhow!(USAGE))?),
        };
        let slot: &mut String = match name {
            "profile" => &mut profile,
            "owner" => &mut owner,
            "hour" => &mut hour,
            "evidence" => &mut evidence,
            _ => bail!(USAGE),
        };
        *slot = value;
    }
    ensure!(
        !profile.is_empty() && !owner.is_empty() && !evidence.is_empty(),
        USAGE
    );
    let hour = DateTime::parse_from_rfc3339(&hour)
        .context("invalid -hour")?
        .to_utc();
    let mut data = Vec::new();
    if evidence == "-" {
        std::io::stdin().read_to_end(&mut data)?;
    } else {
        data = std::fs::read(&evidence).with_context(|| format!("read {evidence}"))?;
    }
    Ok(Request {
        profile,
        owner,
        hour,
        key_prefix: String::new(),
        evidence: serde_json::from_slice(&data).context("invalid evidence")?,
    })
}

pub async fn command(settings: &Settings, arguments: &[String]) -> Result<()> {
    let mut request = parse(arguments)?;
    request.key_prefix.clone_from(&settings.prefix);
    let client = settings.primary_client().await?;
    let store: Arc<dyn Objects> = Arc::new(Bucket::new(client, &settings.bucket, 0));
    println!("{}", go_json(&force(&*store, &request).await?));
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::archive::Archive;
    use crate::file::Row;
    use crate::manifest::{Manifest, parse_stamp};
    use crate::testing::{Memory, directory, instruments};

    const PREFIX: &str = "jammy-a/raw/profile=solar/dt=2026-11-23/hour=12/";

    async fn fixture() -> (Arc<Memory>, Request) {
        let store = Arc::new(Memory::default());
        let dir = directory();
        let archive = Archive::new(store.clone(), dir.path().to_owned(), 1, instruments());
        let hour = parse_stamp("2026-11-23T12:00:00.000Z").unwrap();
        for (first, last, ids) in [(3, 4, ["b", "a"]), (5, 5, ["d", "c"])] {
            let rows = ids.map(|id| {
                Ok(Row {
                    event_id: id.into(),
                    profile: "solar".into(),
                    ingest_id: "a1".into(),
                    schema_version: 1,
                    event_time: hour.timestamp_millis() + last as i64,
                    ..Row::default()
                })
            });
            let manifest = Manifest {
                source: "jetstream".into(),
                stream: Some("raw-a1".into()),
                first_seq: Some(first),
                last_seq: Some(last),
                sequence_ranges: vec![[first, last]],
                ..Manifest::default()
            };
            let key = format!("{PREFIX}a1-{first}-{last}.parquet");
            archive
                .write(&key, rows.into_iter(), manifest)
                .await
                .unwrap();
        }
        let evidence = Evidence {
            failback_id: "fb-1".into(),
            lease_epoch: 3,
            ingest_gone_at: "2026-11-23T12:30:00Z".into(),
            stream: "raw-a1".into(),
            stream_last_seq: 9,
            first_seq: 3,
            final_seq: 5,
            rows: 4,
            event_ids_sha256: digest(b"a\nb\nc\nd\n"),
        };
        let request = Request {
            profile: "solar".into(),
            owner: "a1".into(),
            hour,
            key_prefix: "jammy-a/".into(),
            evidence,
        };
        (store, request)
    }

    #[tokio::test]
    async fn seals_once_and_keeps_the_watermark() {
        let (store, request) = fixture().await;
        let first = force(&*store, &request).await.unwrap();
        assert!(first.created);
        assert_eq!((first.files, first.rows), (2, 4));
        assert_eq!(first.watermark, "2026-11-23T12:00:00.005Z");
        let stored = store.read(&first.key).unwrap();
        let text = std::str::from_utf8(&stored).unwrap();
        assert!(text.contains(r#""closure":{"reason":"ingest_stopped","failback_id":"fb-1","#));
        assert!(!force(&*store, &request).await.unwrap().created);
        assert_eq!(store.read(&first.key).unwrap(), stored);
        store.set(&first.key, r#"{"files":[],"rows":1,"sealed_at":"x"}"#);
        let conflict = force(&*store, &request).await.unwrap_err();
        assert!(conflict.is::<Conflict>());
    }

    #[tokio::test]
    async fn rejects_mismatches() {
        type Change = fn(&Memory, &mut Request);
        let cases: [(&str, Change); 9] = [
            ("incomplete", |_, r| r.evidence.lease_epoch = 0),
            ("ingest_gone_at", |_, r| {
                r.evidence.ingest_gone_at = "x".into()
            }),
            ("whole hour", |_, r| r.hour += TimeDelta::minutes(1)),
            ("no files for owner", |_, r| r.owner = "a9".into()),
            ("stream differs", |_, r| r.evidence.stream = "raw-a2".into()),
            ("stored sequence", |_, r| r.evidence.first_seq = 2),
            ("stored rows", |_, r| r.evidence.rows = 5),
            ("digest", |_, r| r.evidence.event_ids_sha256 = "00".into()),
            ("parquet without manifest", |s, _| {
                s.remove(&format!("{PREFIX}a1-5-5.manifest.json"));
            }),
        ];
        for (want, change) in cases {
            let (store, mut request) = fixture().await;
            change(&store, &mut request);
            let error = format!("{:#}", force(&*store, &request).await.unwrap_err());
            assert!(error.contains(want), "{want}: {error}");
            assert!(
                store
                    .written("jammy-a/raw/")
                    .iter()
                    .all(|key| !key.contains("_SEALED"))
            );
        }
        let (store, request) = fixture().await;
        store.set(
            &format!("{}a1-9-9.parquet", PREFIX.replace("raw/", "raw-late/")),
            "x",
        );
        let error = force(&*store, &request).await.unwrap_err().to_string();
        assert!(error.contains("raw-late"), "{error}");
    }

    #[test]
    fn parses_arguments() {
        let dir = directory();
        let path = dir.path().join("evidence.json");
        std::fs::write(&path, r#"{"failback_id":"fb","rows":3}"#).unwrap();
        let path = path.to_str().unwrap();
        let line = |text: &str| -> Result<Request> {
            parse(&text.split(' ').map(str::to_owned).collect::<Vec<_>>())
        };
        let hour = "2026-11-23T21:00:00+09:00";
        let request = line(&format!(
            "-profile solar --owner=a1 -hour {hour} -evidence {path}"
        ))
        .unwrap();
        assert_eq!(stamp(request.hour), "2026-11-23T12:00:00.000Z");
        assert_eq!((request.owner.as_str(), request.evidence.rows), ("a1", 3));
        assert!(line(&format!("-owner a1 -hour {hour} -evidence {path}")).is_err());
        assert!(line(&format!("-profile p -owner a1 -hour x -evidence {path}")).is_err());
        std::fs::write(path, r#"{"unknown":1}"#).unwrap();
        assert!(
            line(&format!(
                "-profile p -owner a1 -hour {hour} -evidence {path}"
            ))
            .is_err()
        );
    }
}

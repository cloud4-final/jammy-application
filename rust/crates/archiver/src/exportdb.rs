use std::collections::HashSet;
use std::time::Duration;

use anyhow::{Result, anyhow, bail, ensure};
use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use deadpool_postgres::{Pool, Transaction};
use futures::{TryStreamExt, pin_mut};
use jammy_s3::normalize_prefix;
use serde::{Deserialize, Serialize};
use tokio_postgres::error::SqlState;

use crate::archive::Archive;
use crate::file::Row;
use crate::index::{Index, hour_prefix};
use crate::manifest::{self, Conflict, Ref, put_json, put_json_once, stamp};

const LOCK_QUERY: &str =
    "SELECT pg_try_advisory_xact_lock(hashtext('jammy'), hashtext('archive_exports'))";
const MIN_BACKOFF: Duration = Duration::from_secs(2);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
const ALERT_AFTER: u32 = 10;
const ROW_BUFFER: usize = 256;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Export {
    pub partition_name: String,
    pub files: Vec<Ref>,
    pub rows: i64,
    pub exported_at: String,
}

#[derive(Clone, Debug, PartialEq)]
struct Status {
    oid: u32,
    xid: String,
    event_id: String,
    rows: i64,
}

struct Prepared {
    status: Status,
    export: Export,
    files: Vec<(Ref, manifest::Manifest)>,
}

struct Group {
    profile: String,
    hour: DateTime<Utc>,
    version: i32,
}

enum Step {
    Busy,
    Flushed,
    Idle,
    Exported(Prepared),
}

pub struct Exporter {
    pool: Pool,
    archive: Archive,
    lateness: TimeDelta,
    key_prefix: String,
    index: Option<Index>,
    last_export: String,
    pending: Option<Prepared>,
    lock_timeouts: u32,
}

pub fn is_lock_timeout(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<tokio_postgres::Error>())
        .any(|cause| cause.code() == Some(&SqlState::LOCK_NOT_AVAILABLE))
}

fn partition_hour(name: &str) -> Result<DateTime<Utc>> {
    let digits = name.strip_prefix("raw_events_").unwrap_or_default();
    Ok(NaiveDateTime::parse_from_str(&format!("{digits}00"), "%Y%m%d%H%M")?.and_utc())
}

fn backoff(timeouts: u32) -> Duration {
    match timeouts {
        0 => Duration::ZERO,
        n => (MIN_BACKOFF * (1 << (n - 1).min(5))).min(MAX_BACKOFF),
    }
}

async fn locked(tx: &Transaction<'_>) -> Result<bool> {
    Ok(tx.query_one(LOCK_QUERY, &[]).await?.get(0))
}

async fn oldest(tx: &Transaction<'_>) -> Result<String> {
    let row = tx
        .query_one(
            "SELECT COALESCE(min(c.relname::text),'') FROM pg_inherits i
             JOIN pg_class c ON c.oid=i.inhrelid
             WHERE i.inhparent='jammy.raw_events'::regclass AND c.relname ~ '^raw_events_[0-9]{10}$'",
            &[],
        )
        .await?;
    Ok(row.get(0))
}

async fn status(tx: &Transaction<'_>, relation: &str) -> Result<Status> {
    let query = format!(
        "SELECT to_regclass($1)::oid, COALESCE(last.xid,'0'), COALESCE(last.event_id,''),
            (SELECT count(*) FROM {relation})
         FROM (SELECT 1) seed LEFT JOIN LATERAL (
            SELECT r.ingest_xid::text AS xid, r.event_id FROM {relation} r
            ORDER BY r.ingest_xid DESC, r.event_id DESC LIMIT 1
         ) last ON true"
    );
    let row = tx.query_one(&query, &[&relation]).await?;
    Ok(Status {
        oid: row.get(0),
        xid: row.get(1),
        event_id: row.get(2),
        rows: row.get(3),
    })
}

async fn processed(tx: &Transaction<'_>, status: &Status) -> Result<bool> {
    let row = tx
        .query_one(
            "SELECT EXISTS(SELECT FROM jammy.consumer_cursor)
                AND NOT EXISTS(SELECT FROM jammy.consumer_cursor WHERE (last_xid,last_event_id) < ($1::text::xid8,$2))
                AND $1::text::xid8 < pg_snapshot_xmin(pg_current_snapshot())",
            &[&status.xid, &status.event_id],
        )
        .await?;
    Ok(row.get(0))
}

async fn groups(tx: &Transaction<'_>, relation: &str) -> Result<Vec<Group>> {
    let query = format!(
        "SELECT DISTINCT profile,date_trunc('hour',event_time,'UTC'),schema_version::int4
         FROM {relation} ORDER BY 1,2,3"
    );
    let mut groups: Vec<Group> = Vec::new();
    for row in tx.query(&query, &[]).await? {
        let group = Group {
            profile: row.get(0),
            hour: row.get(1),
            version: row.get(2),
        };
        ensure!(
            groups
                .last()
                .is_none_or(|last| (&last.profile, last.hour) != (&group.profile, group.hour)),
            "multiple schema versions share one direct DB archive key"
        );
        groups.push(group);
    }
    Ok(groups)
}

fn archived_row(row: &tokio_postgres::Row) -> Result<Row> {
    let text =
        |column: usize| -> Result<bytes::Bytes> { Ok(row.try_get::<_, String>(column)?.into()) };
    Ok(Row {
        event_id: text(0)?,
        routing_key: text(1)?,
        profile: text(2)?,
        schema_version: row.try_get(3)?,
        event_time: row.try_get::<_, DateTime<Utc>>(4)?.timestamp_millis(),
        received_at: row.try_get::<_, DateTime<Utc>>(5)?.timestamp_millis(),
        ingest_id: text(6)?,
        primary_value: row.try_get(7)?,
        payload: row.try_get::<_, Vec<u8>>(8)?.into(),
    })
}

impl Exporter {
    pub fn new(pool: Pool, archive: Archive, lateness: TimeDelta, key_prefix: &str) -> Self {
        Self {
            pool,
            archive,
            lateness,
            key_prefix: key_prefix.to_owned(),
            index: None,
            last_export: String::new(),
            pending: None,
            lock_timeouts: 0,
        }
    }

    pub fn lock_backoff(&self) -> Duration {
        backoff(self.lock_timeouts)
    }

    pub fn lock_alert(&self) -> bool {
        self.lock_timeouts >= ALERT_AFTER
    }

    pub async fn export_next(&mut self) -> Result<bool> {
        let result = self.advance().await;
        match &result {
            Err(error) if is_lock_timeout(error) => self.lock_timeouts += 1,
            _ => self.lock_timeouts = 0,
        }
        result
    }

    async fn advance(&mut self) -> Result<bool> {
        let pool = self.pool.clone();
        let mut client = pool.get().await?;
        let mut prepared = None;
        let step = async {
            let tx = client.transaction().await?;
            let step = self.export(&tx, &mut prepared).await?;
            tx.commit().await?;
            Ok(step)
        }
        .await;
        let exported = match step {
            Ok(Step::Busy) if self.index.is_none() => return Ok(false),
            Ok(Step::Flushed) => return Ok(false),
            Ok(Step::Busy | Step::Idle) => false,
            Ok(Step::Exported(done)) => {
                let index = self.index.as_mut().expect("index is loaded");
                let mut recorded = Ok(());
                for (reference, manifest) in done.files {
                    recorded = recorded.and_then(|()| index.record(reference, manifest, "db"));
                }
                if let Err(error) = recorded {
                    self.index = None;
                    return Err(error);
                }
                self.last_export = done.export.partition_name;
                true
            }
            Err(error) => {
                if is_lock_timeout(&error) {
                    self.pending = prepared;
                }
                self.index = None;
                return Err(error);
            }
        };
        let tx = client.transaction().await?;
        if locked(&tx).await? {
            self.sync_index(&tx).await?;
            let open = oldest(&tx).await?;
            self.flush(&tx, &open).await?;
        }
        tx.commit().await?;
        Ok(exported)
    }

    async fn export(&mut self, tx: &Transaction<'_>, slot: &mut Option<Prepared>) -> Result<Step> {
        if !locked(tx).await? {
            return Ok(Step::Busy);
        }
        let retry = self.pending.take();
        self.sync_index(tx).await?;
        let name = oldest(tx).await?;
        let closed = match name.as_str() {
            "" => false,
            name => Utc::now() >= partition_hour(name)? + TimeDelta::hours(1),
        };
        if !closed {
            self.flush(tx, &name).await?;
            return Ok(Step::Flushed);
        }
        let relation = format!("\"jammy\".\"{name}\"");
        let current = status(tx, &relation).await?;
        if current.rows > 0 && !processed(tx, &current).await? {
            return Ok(Step::Idle);
        }
        let mut prepared = match retry {
            Some(retry) if retry.export.partition_name == name && retry.status == current => {
                for (reference, _) in &retry.files {
                    self.archive.verify(reference).await?;
                }
                retry
            }
            _ => self.prepare(tx, &name, &relation, &current).await?,
        };
        let key = format!(
            "{}exports/direct-db/{name}.json",
            normalize_prefix(&self.key_prefix)
        );
        let store = &*self.archive.objects;
        let written = put_json_once(store, &key, &mut prepared.export, |existing, wanted| {
            existing.partition_name == wanted.partition_name
                && existing.rows == wanted.rows
                && existing.files == wanted.files
        })
        .await;
        let digest = match written {
            Err(error) if error.is::<Conflict>() => put_json(store, &key, &prepared.export).await?,
            written => written?,
        };
        let exported_at = prepared.export.exported_at.clone();
        let prepared = slot.insert(prepared);
        self.detach(tx, &relation, &current).await?;
        tx.execute(
            "INSERT INTO jammy.archive_exports (partition_name,s3_key,rows,sha256,exported_at,dropped_at)
             VALUES($1,$2,$3,$4,$5::text::timestamptz,now())
             ON CONFLICT (partition_name) DO UPDATE SET s3_key=EXCLUDED.s3_key,rows=EXCLUDED.rows,sha256=EXCLUDED.sha256,
             exported_at=EXCLUDED.exported_at,dropped_at=EXCLUDED.dropped_at",
            &[&name, &key, &prepared.status.rows, &digest, &exported_at],
        )
        .await?;
        tx.batch_execute(&format!(
            "ALTER TABLE jammy.raw_events DETACH PARTITION {relation}; DROP TABLE {relation}"
        ))
        .await?;
        Ok(Step::Exported(slot.take().expect("export is prepared")))
    }

    async fn detach(&self, tx: &Transaction<'_>, relation: &str, before: &Status) -> Result<()> {
        tx.batch_execute(&format!(
            "SET LOCAL lock_timeout='2s';
             LOCK TABLE ONLY jammy.raw_events IN ACCESS EXCLUSIVE MODE;
             LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE"
        ))
        .await?;
        if status(tx, relation).await? != *before {
            bail!("partition changed while uploading");
        }
        Ok(())
    }

    async fn sync_index(&mut self, tx: &Transaction<'_>) -> Result<()> {
        let rows = tx
            .query(
                "SELECT partition_name FROM jammy.archive_exports
                 WHERE dropped_at IS NOT NULL ORDER BY partition_name",
                &[],
            )
            .await?;
        let latest = rows.last().map(|row| row.get(0)).unwrap_or_default();
        if self.index.is_some() && self.last_export == latest {
            return Ok(());
        }
        let archived: HashSet<String> = rows.iter().map(|row| row.get(0)).collect();
        let index = Index::load(
            self.archive.objects.clone(),
            &self.key_prefix,
            self.archive.instruments.clone(),
            Box::new(move |manifest| {
                manifest.source == "direct-db"
                    && manifest
                        .partition_name
                        .as_ref()
                        .is_some_and(|name| archived.contains(name))
            }),
        )
        .await?;
        self.index = Some(index);
        self.last_export = latest;
        Ok(())
    }

    async fn stage(
        &self,
        tx: &Transaction<'_>,
        relation: &str,
        group: &Group,
        key: &str,
        name: &str,
    ) -> Result<(Ref, manifest::Manifest)> {
        let query = format!(
            "SELECT event_id,routing_key,profile,schema_version::int4,event_time,received_at,ingest_id,primary_value,payload
             FROM {relation} WHERE profile=$1 AND event_time >= $2 AND event_time < $3 AND schema_version=$4
             ORDER BY ingest_xid,event_id"
        );
        let end = group.hour + TimeDelta::hours(1);
        let parameters: [&(dyn tokio_postgres::types::ToSql + Sync); 4] =
            [&group.profile, &group.hour, &end, &group.version];
        let rows = tx.query_raw(&query, parameters).await?;
        let (sender, mut receiver) = tokio::sync::mpsc::channel(ROW_BUFFER);
        let feed = async move {
            pin_mut!(rows);
            loop {
                let row = match rows.try_next().await {
                    Ok(Some(row)) => archived_row(&row),
                    Ok(None) => return,
                    Err(error) => Err(anyhow!(error)),
                };
                let last = row.is_err();
                if sender.send(row).await.is_err() || last {
                    return;
                }
            }
        };
        let manifest = manifest::Manifest {
            source: "direct-db".to_owned(),
            partition_name: Some(name.to_owned()),
            ..manifest::Manifest::default()
        };
        let source = std::iter::from_fn(move || receiver.blocking_recv());
        let (written, ()) = tokio::join!(self.archive.write(key, source, manifest), feed);
        written
    }

    async fn prepare(
        &self,
        tx: &Transaction<'_>,
        name: &str,
        relation: &str,
        current: &Status,
    ) -> Result<Prepared> {
        let index = self.index.as_ref().expect("index is loaded");
        let mut files = Vec::new();
        for group in groups(tx, relation).await? {
            let prefix = hour_prefix(&self.key_prefix, &group.profile, group.hour);
            let key = index.target(&format!("{prefix}db-{name}.parquet"), "db");
            files.push(self.stage(tx, relation, &group, &key, name).await?);
        }
        let references: Vec<_> = files
            .iter()
            .map(|(reference, _)| reference.clone())
            .collect();
        let archived: i64 = references.iter().map(|reference| reference.rows).sum();
        ensure!(archived == current.rows, "partition changed during export");
        Ok(Prepared {
            status: current.clone(),
            export: Export {
                partition_name: name.to_owned(),
                files: references,
                rows: current.rows,
                exported_at: stamp(Utc::now()),
            },
            files,
        })
    }

    async fn flush(&mut self, tx: &Transaction<'_>, open: &str) -> Result<()> {
        let last: String = tx
            .query_one(
                "SELECT COALESCE(max(partition_name),'') FROM jammy.archive_exports
                 WHERE dropped_at IS NOT NULL AND ($1='' OR partition_name < $1)",
                &[&open],
            )
            .await?
            .get(0);
        if last.is_empty() {
            return Ok(());
        }
        let watermark = partition_hour(&last)? + TimeDelta::hours(1);
        let index = self.index.as_mut().expect("index is loaded");
        index.flush("db", Some(watermark), self.lateness).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_backoff_is_bounded() {
        let seconds: Vec<_> = (0..9).map(|n| backoff(n).as_secs()).collect();
        assert_eq!(seconds, [0, 2, 4, 8, 16, 32, 60, 60, 60]);
    }

    #[test]
    fn parses_partition_hour() {
        let hour = partition_hour("raw_events_2026112312").unwrap();
        assert_eq!(stamp(hour), "2026-11-23T12:00:00.000Z");
        assert!(partition_hour("raw_events_x").is_err());
    }
}

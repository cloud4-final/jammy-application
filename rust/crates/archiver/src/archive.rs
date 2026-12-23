use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use jammy_common::problem::go_json;
use jammy_s3::{Objects, PARQUET, Source};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Semaphore;

use crate::file::{self, Row, Staged};
use crate::instruments::Instruments;
use crate::manifest::{Manifest, Ref, manifest_key, put_json, stamp};
use crate::secondary::{ReplicaObject, Uploader};

const FILES_IN_FLIGHT: usize = 4;
const READ_BUFFER: usize = 128 << 10;

#[derive(Serialize, Deserialize)]
struct Coverage {
    stream: Option<String>,
    sequence_ranges: Vec<[u64; 2]>,
}

#[derive(Clone)]
pub struct Archive {
    pub objects: Arc<dyn Objects>,
    pub dir: PathBuf,
    pub level: i32,
    pub instruments: Instruments,
    pub secondary: Option<Arc<Uploader>>,
    slots: Arc<Semaphore>,
}

impl Archive {
    pub fn new(
        objects: Arc<dyn Objects>,
        dir: PathBuf,
        level: i32,
        instruments: Instruments,
    ) -> Self {
        Self {
            objects,
            dir,
            level,
            instruments,
            secondary: None,
            slots: Arc::new(Semaphore::new(FILES_IN_FLIGHT)),
        }
    }

    pub async fn write<I>(&self, key: &str, rows: I, manifest: Manifest) -> Result<(Ref, Manifest)>
    where
        I: Iterator<Item = Result<Row>> + Send + 'static,
    {
        let _slot = self.slots.acquire().await?;
        let coverage = (!manifest.sequence_ranges.is_empty()).then(|| {
            go_json(&Coverage {
                stream: manifest.stream.clone(),
                sequence_ranges: manifest.sequence_ranges.clone(),
            })
        });
        let (dir, level) = (self.dir.clone(), self.level);
        let staged = tokio::task::spawn_blocking(move || file::stage(&dir, rows, level, coverage))
            .await?
            .with_context(|| format!("stage archive {key}"))?;
        self.commit(key, &staged, manifest).await
    }

    async fn commit(
        &self,
        key: &str,
        staged: &Staged,
        mut manifest: Manifest,
    ) -> Result<(Ref, Manifest)> {
        let reference = Ref {
            key: key.to_owned(),
            rows: staged.rows,
            sha256: staged.sha256.clone(),
        };
        let started = Instant::now();
        let source = Source::File(staged.file.path().to_owned());
        self.objects
            .put(key, source, staged.size, PARQUET)
            .await
            .with_context(|| format!("upload archive {key}"))?;
        self.instruments
            .upload_duration
            .observe(started.elapsed().as_secs_f64());
        self.instruments.upload_bytes.inc_by(staged.size);
        self.instruments.raw_bytes.inc_by(staged.raw_bytes);
        self.verify(&reference)
            .await
            .with_context(|| format!("verify archive {key}"))?;
        if let Some(secondary) = &self.secondary {
            let object = ReplicaObject {
                key: key.to_owned(),
                size: staged.size as i64,
                sha256: staged.sha256.clone(),
                primary_etag: String::new(),
            };
            secondary
                .enqueue(object, Some(staged.file.path()))
                .await
                .with_context(|| format!("enqueue archive {key}"))?;
        }
        manifest.version = 1;
        manifest.rows = staged.rows;
        manifest.sha256.clone_from(&staged.sha256);
        manifest.schema_version = staged.schema_version;
        manifest.min_event_time = stamp(staged.min_time);
        manifest.max_event_time = stamp(staged.max_time);
        put_json(&*self.objects, &manifest_key(key), &manifest).await?;
        self.instruments.file("ok");
        Ok((reference, manifest))
    }

    pub async fn verify(&self, reference: &Ref) -> Result<()> {
        let mut body = self.objects.get(&reference.key).await?;
        let mut hash = Sha256::new();
        let mut buffer = vec![0; READ_BUFFER];
        loop {
            match body.read(&mut buffer).await? {
                0 => break,
                read => hash.update(&buffer[..read]),
            }
        }
        if hex::encode(hash.finalize()) != reference.sha256 {
            bail!("archived Parquet checksum differs");
        }
        Ok(())
    }

    pub async fn inspect(&self, key: &str) -> Result<Option<Manifest>> {
        let _slot = self.slots.acquire().await?;
        let mut body = self.objects.get(key).await?;
        let staged = tempfile::Builder::new()
            .prefix("jammy-verify-")
            .suffix(".parquet")
            .tempfile_in(&self.dir)?;
        let mut output = tokio::fs::File::from_std(staged.reopen()?);
        let mut hash = Sha256::new();
        let mut buffer = vec![0; READ_BUFFER];
        loop {
            match body.read(&mut buffer).await? {
                0 => break,
                read => {
                    hash.update(&buffer[..read]);
                    output.write_all(&buffer[..read]).await?;
                }
            }
        }
        output.flush().await?;
        let footer = tokio::task::spawn_blocking(move || file::footer(staged.path())).await??;
        let Some(coverage) = footer.coverage else {
            return Ok(None);
        };
        let coverage: Coverage = serde_json::from_str(&coverage)?;
        Ok(Some(Manifest {
            version: 1,
            rows: footer.rows,
            sha256: hex::encode(hash.finalize()),
            min_event_time: stamp(footer.min_time),
            max_event_time: stamp(footer.max_time),
            source: "jetstream".to_owned(),
            stream: coverage.stream,
            schema_version: footer.schema_version,
            sequence_ranges: coverage.sequence_ranges,
            ..Manifest::default()
        }))
    }
}

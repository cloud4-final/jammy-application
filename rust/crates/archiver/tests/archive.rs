use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use anyhow::{Result, bail};
use archiver::archive::Archive;
use archiver::exportdb::{Export, Exporter, is_lock_timeout};
use archiver::index::{Document, hour_prefix};
use archiver::instruments::Instruments;
use archiver::manifest::{Manifest, digest, manifest_key, read_json};
use async_nats::HeaderMap;
use async_nats::jetstream::{self, stream};
use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::Credentials;
use bytes::Bytes;
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use deadpool_postgres::Pool;
use jammy_common::obs::Metrics;
use jammy_common::{dbx, pb};
use jammy_s3::{Bucket, Endpoint, Objects, PARQUET, Reader, Source, build, read_all, sdk};
use prost::Message;

struct Container(String);

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", "-v", &self.0])
            .output();
    }
}

fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn launch(port: &str, args: &[&str]) -> (Container, String) {
    let publish = format!("127.0.0.1::{port}");
    let container = Container(docker(&[&["run", "-d", "-p", &publish], args].concat()));
    let address = docker(&["port", &container.0, &format!("{port}/tcp")]);
    (container, address)
}

async fn eventually<F: AsyncFnMut() -> bool>(what: &str, mut check: F) {
    for _ in 0..900 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out: {what}");
}

struct Storage {
    _container: Container,
    endpoint: String,
    client: Client,
}

impl Storage {
    async fn start(buckets: &[&str]) -> Self {
        let (container, address) = launch(
            "8333",
            &["chrislusf/seaweedfs:4.54", "server", "-s3", "-dir=/data"],
        );
        let endpoint = format!("http://{address}");
        let credentials = Credentials::new("test", "test", None, None, "test");
        let config = sdk("us-east-1", Some(credentials), false).await.unwrap();
        let client = build(
            &config,
            Endpoint {
                url: Some(endpoint.clone()),
                path_style: true,
                retry: false,
            },
        );
        for bucket in buckets {
            eventually("bucket", async || {
                let created = client.create_bucket().bucket(*bucket).send();
                tokio::time::timeout(Duration::from_secs(3), created)
                    .await
                    .is_ok_and(|result| result.is_ok())
            })
            .await;
        }
        Self {
            _container: container,
            endpoint,
            client,
        }
    }
}

struct FailingSeal {
    inner: Bucket,
    fail: AtomicBool,
}

#[async_trait]
impl Objects for FailingSeal {
    async fn put(&self, key: &str, source: Source, size: u64, media: &str) -> Result<()> {
        if key.ends_with("/_SEALED-db.json") && self.fail.load(SeqCst) {
            bail!("seal write failed");
        }
        self.inner.put(key, source, size, media).await
    }
    async fn get(&self, key: &str) -> Result<Reader> {
        self.inner.get(key).await
    }
    async fn exists(&self, key: &str) -> Result<bool> {
        self.inner.exists(key).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix).await
    }
    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<bool> {
        self.inner.put_if_absent(key, data).await
    }
}

fn instruments() -> Instruments {
    Instruments::new(&Metrics::new("archiver", "test", "test").unwrap(), &[]).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn bucket_contract() {
    let storage = Storage::start(&["jammy"]).await;
    let bucket = Bucket::new(storage.client.clone(), "jammy", 0);
    assert!(!bucket.exists("a/one").await.unwrap());
    assert!(bucket.put_if_absent("a/one", "1".into()).await.unwrap());
    assert!(!bucket.put_if_absent("a/one", "2".into()).await.unwrap());
    assert_eq!(read_all(&bucket, "a/one").await.unwrap(), b"1");
    assert!(!bucket.exists("a/on").await.unwrap());
    let large = Bytes::from(vec![7; (64 << 20) + 1]);
    let size = large.len() as u64;
    bucket
        .put("a/two", Source::Bytes(large.clone()), size, PARQUET)
        .await
        .unwrap();
    assert_eq!(
        digest(&read_all(&bucket, "a/two").await.unwrap()),
        digest(&large)
    );
    assert_eq!(bucket.list("a/").await.unwrap(), ["a/one", "a/two"]);
}

struct Database {
    _container: Container,
    pool: Pool,
}

impl Database {
    async fn start() -> Self {
        let (container, address) = launch(
            "5432",
            &[
                "-e",
                "POSTGRES_PASSWORD=test",
                "--tmpfs",
                "/var/lib/postgresql/data",
                "postgres:17.12-trixie",
            ],
        );
        let dsn = format!("postgres://postgres:test@{address}/postgres?sslmode=disable");
        let pool = dbx::Settings::parse(&dsn, 8).unwrap().open().unwrap();
        eventually("postgres", async || {
            dbx::ping(&pool, Duration::from_secs(1)).await
        })
        .await;
        let database = Self {
            _container: container,
            pool,
        };
        let migrations = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../contracts/db/migrations/"
        );
        for name in ["0001_init", "0002_direct_db_xid_cursor"] {
            let sql = std::fs::read_to_string(format!("{migrations}{name}.up.sql")).unwrap();
            database.execute(&sql).await;
        }
        database
    }

    async fn execute(&self, sql: &str) {
        let client = self.pool.get().await.unwrap();
        client.batch_execute(sql).await.unwrap();
    }

    async fn partition(&self, at: DateTime<Utc>) -> String {
        let name = format!("raw_events_{}", at.format("%Y%m%d%H"));
        let end = at + TimeDelta::hours(1);
        self.execute(&format!(
            "CREATE TABLE jammy.{name} PARTITION OF jammy.raw_events FOR VALUES FROM ('{at}') TO ('{end}')"
        ))
        .await;
        name
    }

    async fn insert(&self, id: &str, profile: &str, event: DateTime<Utc>, received: DateTime<Utc>) {
        self.execute(&format!(
            "INSERT INTO jammy.raw_events (event_id,routing_key,profile,schema_version,event_time,received_at,ingest_id,primary_value,payload)
             VALUES ('{id}','a','{profile}',1,'{event}','{received}','pg',1,'\\x01'::bytea)"
        ))
        .await;
    }

    async fn advance_cursor(&self) {
        self.execute(
            "DELETE FROM jammy.consumer_cursor;
             INSERT INTO jammy.consumer_cursor (consumer,last_xid,last_event_id)
             SELECT 'processor',ingest_xid,event_id FROM jammy.raw_events ORDER BY ingest_xid DESC,event_id DESC LIMIT 1",
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn direct_database_export() {
    let (storage, database) = tokio::join!(Storage::start(&["jammy"]), Database::start());
    let bucket = Bucket::new(storage.client.clone(), "jammy", 0);
    let store = Arc::new(FailingSeal {
        inner: bucket.clone(),
        fail: AtomicBool::new(true),
    });
    let stage = tempfile::tempdir().unwrap();
    let metrics = instruments();
    let archive = Archive::new(store.clone(), stage.path().to_owned(), 1, metrics.clone());
    let exporter = |prefix: &str| {
        Exporter::new(
            database.pool.clone(),
            archive.clone(),
            TimeDelta::minutes(10),
            prefix,
        )
    };
    let uploads = || metrics.files.with_label_values(&["ok", ""]).get();
    let start = Utc::now().duration_trunc(TimeDelta::hours(1)).unwrap() - TimeDelta::hours(7);
    let partition = database.partition(start).await;
    let solar = start - TimeDelta::hours(1);
    database.insert("row-a", "solar", solar, start).await;
    database.insert("row-b", "synth-large", start, start).await;

    let mut first = exporter("");
    assert!(!first.export_next().await.unwrap());
    database.advance_cursor().await;

    let folder = hour_prefix("", "solar", solar);
    let solar_file = format!("{folder}db-{partition}.parquet");
    let stale = Source::Bytes("different bytes".into());
    bucket.put(&solar_file, stale, 15, PARQUET).await.unwrap();

    let mut blocker = database.pool.get().await.unwrap();
    let hold = blocker.transaction().await.unwrap();
    let share = "LOCK TABLE ONLY jammy.raw_events IN ACCESS SHARE MODE";
    hold.batch_execute(share).await.unwrap();
    let error = first.export_next().await.unwrap_err();
    assert!(is_lock_timeout(&error), "{error:#}");
    assert_eq!((uploads(), first.lock_backoff().as_secs()), (2, 2));
    let export_key = format!("exports/direct-db/{partition}.json");
    let provisional: Export = read_json(&bucket, &export_key).await.unwrap();
    let mut restarted = exporter("");
    let error = restarted.export_next().await.unwrap_err();
    assert!(is_lock_timeout(&error), "{error:#}");
    assert_eq!(uploads(), 4);
    hold.rollback().await.unwrap();

    let error = first.export_next().await.unwrap_err();
    assert!(
        format!("{error:#}").contains("seal write failed"),
        "{error:#}"
    );
    assert_eq!((uploads(), first.lock_backoff().as_secs()), (4, 0));
    let client = database.pool.get().await.unwrap();
    let row = client
        .query_one(
            "SELECT rows,s3_key,sha256,dropped_at IS NOT NULL,to_regclass('jammy.' || partition_name) IS NULL
             FROM jammy.archive_exports WHERE partition_name=$1",
            &[&partition],
        )
        .await
        .unwrap();
    let export: Export = read_json(&bucket, &export_key).await.unwrap();
    assert_eq!(
        (row.get::<_, i64>(0), row.get::<_, String>(1)),
        (2, export_key.clone())
    );
    let hash = digest(&read_all(&bucket, &export_key).await.unwrap());
    assert_eq!(row.get::<_, String>(2), hash);
    assert!(row.get::<_, bool>(3) && row.get::<_, bool>(4));
    assert_eq!((export.rows, export.files.len()), (2, 2));
    assert_eq!(export.exported_at, provisional.exported_at);
    for file in &export.files {
        archive.verify(file).await.unwrap();
    }

    let seal_key = format!("{folder}_SEALED-db.json");
    assert!(!bucket.exists(&seal_key).await.unwrap());
    store.fail.store(false, SeqCst);
    assert!(!exporter("").export_next().await.unwrap());
    let seal: Document = read_json(&bucket, &seal_key).await.unwrap();
    assert_eq!((seal.rows, seal.files), (1, vec![solar_file]));

    let at = start + TimeDelta::hours(1);
    let name = database.partition(at).await;
    database.insert("first", "solar", at, at).await;
    database.advance_cursor().await;
    let mut changed = exporter("");
    let hold = blocker.transaction().await.unwrap();
    hold.batch_execute(share).await.unwrap();
    assert!(is_lock_timeout(&changed.export_next().await.unwrap_err()));
    hold.rollback().await.unwrap();
    database.insert("second", "solar", at, at).await;
    database.advance_cursor().await;
    assert!(changed.export_next().await.unwrap());
    let key = format!("exports/direct-db/{name}.json");
    let export: Export = read_json(&bucket, &key).await.unwrap();
    assert_eq!((export.rows, export.files.len()), (2, 1));
    archive.verify(&export.files[0]).await.unwrap();

    let at = start + TimeDelta::hours(2);
    let names = [
        database.partition(at).await,
        database.partition(at + TimeDelta::hours(1)).await,
    ];
    database.insert("peer-first", "solar", at, at).await;
    let received = at + TimeDelta::hours(1);
    database.insert("peer-second", "solar", at, received).await;
    let (mut one, mut two) = (exporter("peer"), exporter("peer"));
    assert!(!one.export_next().await.unwrap());
    database.advance_cursor().await;
    assert!(two.export_next().await.unwrap());
    assert!(one.export_next().await.unwrap());
    let folder = hour_prefix("peer", "solar", at);
    let seal: Document = read_json(&bucket, &format!("{folder}_SEALED-db.json"))
        .await
        .unwrap();
    let files = names.map(|name| format!("{folder}db-{name}.parquet"));
    assert_eq!((seal.rows, seal.files), (2, files.to_vec()));
    assert!(std::fs::read_dir(stage.path()).unwrap().next().is_none());
}

struct Process(std::process::Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Running {
    process: Process,
    admin: String,
}

impl Running {
    async fn start(environment: &[(&str, &str)]) -> Self {
        let port = free_port().to_string();
        let child = Command::new(env!("CARGO_BIN_EXE_archiver"))
            .env_clear()
            .env("ADMIN_PORT", &port)
            .envs(environment.iter().copied())
            .stdout(Stdio::inherit())
            .spawn()
            .unwrap();
        let running = Self {
            process: Process(child),
            admin: format!("http://127.0.0.1:{port}"),
        };
        eventually("archiver ready", async || {
            reqwest::get(format!("{}/readyz", running.admin))
                .await
                .is_ok_and(|response| response.status() == 200)
        })
        .await;
        running
    }

    async fn metrics(&self) -> String {
        let response = reqwest::get(format!("{}/metrics", self.admin)).await;
        response.unwrap().text().await.unwrap()
    }

    fn terminate(mut self) {
        let pid = self.process.0.id().to_string();
        assert!(Command::new("kill").arg(pid).status().unwrap().success());
        assert!(self.process.0.wait().unwrap().success());
    }
}

fn message(stream: &str, id: &str, at: DateTime<Utc>) -> (HeaderMap, Bytes) {
    let batch = pb::EventBatch {
        batch_id: id.into(),
        events: vec![pb::Event {
            event_id: id.into(),
            routing_key: "test".into(),
            profile: "synth-small".into(),
            schema_version: 1,
            event_time_unix_ms: at.timestamp_millis(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert("Nats-Msg-Id", id);
    headers.insert("Content-Type", "application/x-protobuf");
    headers.insert("Jammy-Ingest-Id", stream);
    headers.insert("Jammy-Received-At-Ms", at.timestamp_millis().to_string());
    (headers, batch.encode_to_vec().into())
}

#[tokio::test(flavor = "multi_thread")]
async fn process_drains_and_replicates() {
    let (_broker, nats) = launch("4222", &["nats:2.15.3", "-js"]);
    let storage = Storage::start(&["primary", "replica"]).await;
    let url = format!("nats://{nats}");
    let mut connected = None;
    eventually("nats", async || {
        connected = async_nats::connect(&url).await.ok();
        connected.is_some()
    })
    .await;
    let js = jetstream::new(connected.unwrap());
    let stage = tempfile::tempdir().unwrap();
    let leftover: PathBuf = stage.path().join("jammy-leftover.parquet");
    std::fs::write(&leftover, "stale").unwrap();
    let path = stage.path().to_str().unwrap().to_owned();
    let environment = [
        ("SITE_ID", "test"),
        ("INSTANCE_ID", "archiver-test"),
        ("PIPELINE_MODE", "jetstream"),
        ("NATS_URL", url.as_str()),
        ("NATS_STREAMS", "run-a,run-b"),
        ("S3_ENDPOINT", storage.endpoint.as_str()),
        ("S3_REGION", "us-east-1"),
        ("S3_FORCE_PATH_STYLE", "true"),
        ("S3_BUCKET", "primary"),
        ("S3_PREFIX", "site"),
        ("S3_PRIMARY_ACCESS_KEY_ID", "test"),
        ("S3_PRIMARY_SECRET_ACCESS_KEY", "test"),
        ("AWS_ACCESS_KEY_ID", "test"),
        ("AWS_SECRET_ACCESS_KEY", "test"),
        ("STAGE_DIR", path.as_str()),
        ("ARCHIVE_FLUSH_SECONDS", "60"),
        ("ARCHIVE_SECONDARY_ENABLED", "true"),
        ("S3_SECONDARY_ENDPOINT", storage.endpoint.as_str()),
        ("S3_SECONDARY_REGION", "us-east-1"),
        ("S3_SECONDARY_BUCKET", "replica"),
        ("S3_SECONDARY_PREFIX", "copy"),
        ("S3_SECONDARY_FORCE_PATH_STYLE", "true"),
    ];
    for name in ["run-a", "run-b"] {
        js.create_stream(stream::Config {
            name: name.into(),
            subjects: vec![format!("jammy.raw.{name}"), format!("ignore.{name}")],
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let at = "2026-11-23T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
    let folder = hour_prefix("site", "synth-small", at);
    let running = Running::start(&environment).await;
    assert!(!leftover.exists());
    let mut objects = Vec::new();
    for name in ["run-a", "run-b"] {
        for (subject, id) in [("ignore", "skip"), ("jammy.raw", "keep")] {
            let (headers, body) = message(name, &format!("{name}-{id}"), at);
            js.publish_with_headers(format!("{subject}.{name}"), headers, body)
                .await
                .unwrap()
                .await
                .unwrap();
        }
        objects.push(format!("{folder}{name}-2-2.parquet"));
    }
    eventually("messages held", async || {
        running
            .metrics()
            .await
            .lines()
            .any(|line| line.starts_with("jammy_archiver_unacked_messages") && line.ends_with(" 2"))
    })
    .await;
    let primary = Bucket::new(storage.client.clone(), "primary", 0);
    assert!(primary.list("site/raw/").await.unwrap().is_empty());
    running.terminate();
    for object in &objects {
        let manifest: Manifest = read_json(&primary, &manifest_key(object)).await.unwrap();
        assert_eq!((manifest.rows, manifest.version), (1, 1));
        let data = read_all(&primary, object).await.unwrap();
        assert_eq!(digest(&data), manifest.sha256);
    }
    for name in ["run-a", "run-b"] {
        let bound = js.get_stream(name).await.unwrap();
        let info = bound.consumer_info("archiver").await.unwrap();
        assert_eq!((info.num_ack_pending, info.num_pending), (0, 0));
    }

    let restarted = Running::start(&environment).await;
    let replica = Bucket::new(storage.client.clone(), "replica", 0);
    let wanted: Vec<_> = objects
        .iter()
        .map(|object| object.replacen("site/", "copy/", 1))
        .collect();
    eventually("replicas", async || {
        replica.list("copy/").await.unwrap() == wanted
    })
    .await;
    for (object, copy) in objects.iter().zip(&wanted) {
        assert_eq!(
            read_all(&primary, object).await.unwrap(),
            read_all(&replica, copy).await.unwrap()
        );
    }
    let backlog = js.get_stream("archive-secondary-test").await.unwrap();
    eventually("backlog empty", async || {
        backlog.get_info().await.unwrap().state.messages == 0
    })
    .await;
    restarted.terminate();
}

#[test]
fn rejects_invalid_environment() {
    let base = [
        ("SITE_ID", "test"),
        ("INSTANCE_ID", "archiver-test"),
        ("PIPELINE_MODE", "jetstream"),
        ("NATS_URL", "nats://127.0.0.1:1"),
        ("NATS_STREAMS", "a"),
        ("S3_BUCKET", "jammy"),
    ];
    for (name, value, want) in [
        ("S3_BUCKET", "", "S3_BUCKET is required"),
        ("NATS_URL", "", "NATS_URL is required"),
        ("NATS_STREAMS", "a,a", "duplicate stream"),
        (
            "ARCHIVE_FLUSH_SECONDS",
            "0",
            "ARCHIVE_FLUSH_SECONDS must be positive",
        ),
        ("ARCHIVE_FLUSH_SECONDS", "4000000000", "too large to derive"),
        (
            "ARCHIVE_ZSTD_LEVEL",
            "23",
            "ARCHIVE_ZSTD_LEVEL must be in 1..22",
        ),
        (
            "ARCHIVE_FLUSH_BYTES",
            "0",
            "ARCHIVE_FLUSH_BYTES must be positive",
        ),
        ("ACK_WAIT_SECONDS", "0", "invalid ACK_WAIT_SECONDS"),
        ("S3_PRIMARY_ACCESS_KEY_ID", "key", "must be set together"),
        ("ARCHIVE_SECONDARY_ENABLED", "true", "are required when"),
        ("PIPELINE_MODE", "direct-db", "DATABASE_URL is required"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_archiver"))
            .env_clear()
            .envs(base)
            .env(name, value)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains(want),
            "{name}: {error}"
        );
    }
}

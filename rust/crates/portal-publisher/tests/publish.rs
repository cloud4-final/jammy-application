use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use jammy_common::obs::Metrics;
use jammy_s3::{JSON, Objects, Reader, Source};
use portal_publisher::publish::{
    Asset, Outcome, Publisher, Summaries, last_closed_minute, next_tick,
};
use serde_json::{Value, json};
use testkit::Database;
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;

fn at(text: &str) -> DateTime<Utc> {
    format!("2026-11-23T{text}Z").parse().unwrap()
}

#[derive(Default)]
struct Fake {
    rows: Mutex<Vec<(String, Asset)>>,
    minutes: Mutex<Vec<DateTime<Utc>>>,
    query_fails: AtomicBool,
    query_stalls: AtomicBool,
    objects: Mutex<BTreeMap<String, Bytes>>,
    fail: Mutex<Option<&'static str>>,
    delay: Mutex<Duration>,
    active: AtomicUsize,
    most: AtomicUsize,
}

#[async_trait]
impl Summaries for Fake {
    async fn load(&self, minute: DateTime<Utc>) -> Result<Vec<(String, Asset)>> {
        self.minutes.lock().unwrap().push(minute);
        if self.query_stalls.load(SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.query_fails.load(SeqCst) {
            bail!("connection refused");
        }
        Ok(self.rows.lock().unwrap().clone())
    }
}

#[async_trait]
impl Objects for Fake {
    async fn put(&self, key: &str, source: Source, size: u64, media: &str) -> Result<()> {
        assert_eq!(media, JSON);
        self.most
            .fetch_max(self.active.fetch_add(1, SeqCst) + 1, SeqCst);
        let delay = *self.delay.lock().unwrap();
        sleep(delay).await;
        self.active.fetch_sub(1, SeqCst);
        if self
            .fail
            .lock()
            .unwrap()
            .is_some_and(|part| key.contains(part))
        {
            bail!("s3 unavailable");
        }
        let Source::Bytes(body) = source else {
            unreachable!()
        };
        assert_eq!(body.len() as u64, size);
        self.objects.lock().unwrap().insert(key.to_owned(), body);
        Ok(())
    }
    async fn get(&self, _: &str) -> Result<Reader> {
        unreachable!()
    }
    async fn exists(&self, _: &str) -> Result<bool> {
        unreachable!()
    }
    async fn list(&self, _: &str) -> Result<Vec<String>> {
        unreachable!()
    }
    async fn put_if_absent(&self, _: &str, _: Bytes) -> Result<bool> {
        unreachable!()
    }
}

impl Fake {
    fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    fn object(&self, key: &str) -> Value {
        serde_json::from_slice(&self.objects.lock().unwrap()[key]).unwrap()
    }
}

fn rows(tenants: usize) -> Vec<(String, Asset)> {
    let asset = |id: &str, avg_kw| Asset {
        asset_id: id.into(),
        count: 2,
        avg_kw,
        min_kw: 1.0,
        max_kw: 5.0,
        kind: "solar".into(),
        soc_pct: None,
    };
    (1..=tenants)
        .flat_map(|index| {
            let tenant = format!("team-{index}");
            [
                (tenant.clone(), asset("a", 3.0)),
                (tenant, asset("팀<c>", 5.5)),
            ]
        })
        .collect()
}

fn fixture(tenants: usize) -> (Arc<Fake>, Publisher, Metrics) {
    let fake = Arc::new(Fake::default());
    *fake.rows.lock().unwrap() = rows(tenants);
    let metrics = Metrics::new("portal-publisher", "one", "test").unwrap();
    let publisher =
        Publisher::new(fake.clone(), Some(fake.clone()), "site-a/portal/", &metrics).unwrap();
    (fake, publisher, metrics)
}

fn count(metrics: &Metrics, result: &str) -> u64 {
    let text = metrics.render().unwrap();
    let label = format!(r#"result="{result}""#);
    let line = text
        .lines()
        .find(|line| line.starts_with("jammy_portal_publish_total{") && line.contains(&label));
    line.unwrap().rsplit(' ').next().unwrap().parse().unwrap()
}

#[tokio::test(start_paused = true)]
async fn publishes_each_tenant() {
    let (fake, mut publisher, metrics) = fixture(2);
    let gauge = "jammy_portal_publish_last_minute_seconds{";
    assert!(!metrics.render().unwrap().contains(gauge));
    assert_eq!(
        count(&metrics, "ok") + count(&metrics, "skipped") + count(&metrics, "error"),
        0
    );
    assert_eq!(publisher.publish(at("01:01:15")).await, Outcome::Ok);
    assert_eq!(
        fake.keys(),
        [
            "site-a/portal/team-1/1m/202611230100.json",
            "site-a/portal/team-1/latest.json",
            "site-a/portal/team-2/1m/202611230100.json",
            "site-a/portal/team-2/latest.json",
        ]
    );
    let view = fake.object("site-a/portal/team-1/latest.json");
    assert_eq!(
        view,
        json!({
            "tenant_id": "team-1", "minute": "2026-11-23T01:00:00+00:00",
            "assets": [
                {"asset_id": "a", "count": 2, "avg_kw": 3.0, "min_kw": 1.0, "max_kw": 5.0},
                {"asset_id": "팀<c>", "count": 2, "avg_kw": 5.5, "min_kw": 1.0, "max_kw": 5.0},
            ],
            "generated_at": "2026-11-23T01:01:15+00:00",
        })
    );
    assert_eq!(
        view,
        fake.object("site-a/portal/team-1/1m/202611230100.json")
    );
    assert_eq!(count(&metrics, "ok"), 1);
    let line = format!(" {}", at("01:00:00").timestamp());
    let text = metrics.render().unwrap();
    assert!(
        text.lines()
            .any(|text| text.starts_with(gauge) && text.ends_with(&line))
    );
    assert_eq!(publisher.publish(at("01:01:25")).await, Outcome::Ok);
    assert_eq!(fake.keys().len(), 4);
}

#[tokio::test(start_paused = true)]
async fn failed_minutes_are_retried_in_order() {
    let (fake, mut publisher, metrics) = fixture(1);
    fake.query_fails.store(true, SeqCst);
    assert_eq!(publisher.publish(at("01:01:10")).await, Outcome::Error);
    fake.query_fails.store(false, SeqCst);
    fake.query_stalls.store(true, SeqCst);
    let started = Instant::now();
    assert_eq!(publisher.publish(at("01:03:10")).await, Outcome::Error);
    assert_eq!(started.elapsed().as_secs(), 10);
    fake.query_stalls.store(false, SeqCst);
    for _ in 0..3 {
        assert_eq!(publisher.publish(at("01:03:10")).await, Outcome::Ok);
    }
    fake.rows.lock().unwrap().clear();
    assert_eq!(publisher.publish(at("01:04:10")).await, Outcome::Skipped);
    let minutes = fake.minutes.lock().unwrap().clone();
    let expected = [
        "01:00:00", "01:00:00", "01:00:00", "01:01:00", "01:02:00", "01:03:00",
    ];
    assert_eq!(minutes, expected.map(at));
    assert_eq!(
        (count(&metrics, "error"), count(&metrics, "skipped")),
        (2, 1)
    );
}

#[tokio::test(start_paused = true)]
async fn latest_changes_only_after_every_minute_object() {
    let (fake, mut publisher, _) = fixture(20);
    publisher.publish(at("01:01:10")).await;
    let before = fake.object("site-a/portal/team-1/latest.json");
    *fake.fail.lock().unwrap() = Some("team-7/1m/");
    assert_eq!(publisher.publish(at("01:02:10")).await, Outcome::Error);
    assert_eq!(fake.object("site-a/portal/team-1/latest.json"), before);
    *fake.fail.lock().unwrap() = None;
    *fake.delay.lock().unwrap() = Duration::from_secs(1);
    let started = Instant::now();
    assert_eq!(publisher.publish(at("01:02:20")).await, Outcome::Ok);
    assert_eq!(
        (fake.most.load(SeqCst), started.elapsed().as_secs()),
        (8, 6)
    );
    *fake.delay.lock().unwrap() = Duration::from_secs(6);
    let started = Instant::now();
    assert_eq!(publisher.publish(at("01:03:20")).await, Outcome::Error);
    assert_eq!(started.elapsed().as_secs(), 15);
}

fn clock() -> impl Fn() -> DateTime<Utc> {
    let started = Instant::now();
    move || at("01:01:10") + TimeDelta::from_std(started.elapsed()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn schedule_follows_the_clock_and_backs_off() {
    let (fake, mut publisher, metrics) = fixture(1);
    let stop = CancellationToken::new();
    let minute = Duration::from_secs(60);
    let scenario = async {
        sleep(Duration::from_secs(125)).await;
        assert_eq!(fake.minutes.lock().unwrap().len(), 3);
        fake.query_fails.store(true, SeqCst);
        sleep(Duration::from_secs(120)).await;
        assert_eq!(count(&metrics, "error"), 7);
        fake.query_fails.store(false, SeqCst);
        sleep(Duration::from_secs(60)).await;
        stop.cancel();
    };
    tokio::join!(publisher.run(minute, minute, &stop, clock()), scenario);
    let mut minutes = fake.minutes.lock().unwrap().clone();
    minutes.dedup();
    let expected: Vec<_> = (0..minutes.len() as i64)
        .map(|index| at("01:00:00") + TimeDelta::minutes(index))
        .collect();
    assert_eq!(minutes, expected);
    assert_eq!(minutes.len(), 6);
}

#[tokio::test(start_paused = true)]
async fn shutdown_drains_only_within_the_budget() {
    for (drain, objects) in [(3, 2), (1, 0), (0, 0)] {
        let (fake, mut publisher, _) = fixture(1);
        *fake.delay.lock().unwrap() = Duration::from_secs(1);
        let stop = CancellationToken::new();
        let started = Instant::now();
        let cancel = async {
            sleep(Duration::from_millis(500)).await;
            stop.cancel();
        };
        let drain = Duration::from_secs(drain);
        let run = publisher.run(Duration::from_secs(60), drain, &stop, clock());
        tokio::join!(run, cancel);
        assert!(started.elapsed() <= Duration::from_secs(2));
        assert_eq!(
            fake.keys().len().min(2),
            objects.max(usize::from(drain.as_secs() == 1))
        );
    }
}

#[test]
fn computes_ticks() {
    assert_eq!(last_closed_minute(at("01:01:09.999")), at("00:59:00"));
    assert_eq!(last_closed_minute(at("01:01:10")), at("01:00:00"));
    let minute = Duration::from_secs(60);
    let tick = |started, finished| next_tick(at(started), at(finished), minute).as_secs_f64();
    assert_eq!(tick("01:01:10", "01:01:11.5"), 58.5);
    assert_eq!(tick("01:01:09.9", "01:01:09.95"), 0.05);
    assert_eq!(tick("01:01:10", "01:03:00"), 0.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn loads_summaries_in_tenant_order() {
    let database = Database::migrated().await;
    database
        .execute(
            "SELECT jammy.ensure_partitions('3 hours', '24 hours');
             INSERT INTO jammy.assets (asset_id, tenant_id, profile, capacity_kw) VALUES
                 ('b', 'team-1', 'solar', 10), ('a', 'team-1', 'solar', 10), ('c', 'team-0', 'solar', 10);
             INSERT INTO jammy.summary_1m (profile, routing_key, minute, count, sum, min, max)
             SELECT 'solar', id, date_trunc('minute', now()), 4, 10, 1, 5 FROM unnest(ARRAY['a','b','c','other']) id;",
        )
        .await;
    let client = database.pool.get().await.unwrap();
    let query = "SELECT date_trunc('minute', now())";
    let minute = client.query_one(query, &[]).await.unwrap().get(0);
    drop(client);
    let rows = database.pool.load(minute).await.unwrap();
    let ids: Vec<_> = rows
        .iter()
        .map(|(tenant, asset)| (tenant.as_str(), asset.asset_id.as_str(), asset.avg_kw))
        .collect();
    assert_eq!(
        ids,
        [
            ("team-0", "c", 2.5),
            ("team-1", "a", 2.5),
            ("team-1", "b", 2.5)
        ]
    );
    assert!(
        database
            .pool
            .load(minute - TimeDelta::minutes(1))
            .await
            .unwrap()
            .is_empty()
    );
}

#[test]
fn rejects_invalid_environment() {
    for (name, value, want) in [
        ("S3_BUCKET", "", "S3_BUCKET is required"),
        (
            "PORTAL_INTERVAL_SECONDS",
            "0",
            "PORTAL_INTERVAL_SECONDS must be positive",
        ),
        (
            "PORTAL_INTERVAL_SECONDS",
            "-1",
            "invalid PORTAL_INTERVAL_SECONDS",
        ),
        (
            "PORTAL_INTERVAL_SECONDS",
            "1.5",
            "invalid PORTAL_INTERVAL_SECONDS",
        ),
        (
            "PORTAL_INTERVAL_SECONDS",
            "19",
            "PORTAL_INTERVAL_SECONDS must be at least 20",
        ),
        (
            "PORTAL_LIVE_INTERVAL_SECONDS",
            "-1",
            "invalid PORTAL_LIVE_INTERVAL_SECONDS",
        ),
        (
            "PORTAL_LIVE_INTERVAL_SECONDS",
            "5",
            "PORTAL_LIVE_INTERVAL_SECONDS requires PORTAL_AWS_BUCKET",
        ),
        ("LEADER_ELECTION", "leader", "invalid LEADER_ELECTION"),
        (
            "LEADER_ELECTION",
            "kubernetes",
            "LEADER_ELECTION_LEASE is required when",
        ),
        ("DATABASE_URL", "", "DATABASE_URL is required"),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_portal-publisher"))
            .env_clear()
            .envs([("SITE_ID", "a"), ("INSTANCE_ID", "i"), ("S3_BUCKET", "b")])
            .env("DATABASE_URL", "postgres://a@127.0.0.1:1/a")
            .env(name, value)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.starts_with(want),
            "{name}: {error}"
        );
    }
}

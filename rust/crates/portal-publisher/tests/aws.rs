use std::collections::BTreeMap;
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use flate2::read::GzDecoder;
use http::Request;
use jammy_common::obs::Metrics;
use jammy_s3::{Objects, Reader, Source};
use portal_publisher::aws::{Aws, Connect, Put, Store, Target, UPLOAD_TIMEOUT, Uploaded};
use portal_publisher::live::{Current, Live, Readings};
use portal_publisher::publish::{Asset, Outcome, Publisher, Summaries, TenantView};
use portal_publisher::relay::Relay;
use portal_publisher::settings::AwsSettings;
use serde_json::{Value, json};
use testkit::Database;
use tokio::sync::Barrier;
use tokio::time::{Instant, sleep, timeout};
use tower::ServiceExt;

const LATEST: &str = "portal/tenant/latest.json";
const HISTORY: &str = "portal/tenant/1m/202612221059.json";
const LIVE: &str = "portal/_live/now.json.gz";

fn at(time: &str) -> DateTime<Utc> {
    format!("2026-12-22T{time}Z").parse().unwrap()
}

#[derive(Default)]
struct Cloud {
    objects: Mutex<BTreeMap<String, (usize, Bytes)>>,
    epoch: AtomicI64,
    puts: AtomicUsize,
    broken: Mutex<Option<&'static str>>,
    stuck: Mutex<Option<&'static str>>,
    together: Mutex<Option<Arc<Barrier>>>,
    before_put: Mutex<Option<Interference>>,
}

enum Interference {
    Epoch(i64),
    Conflict,
    Publish(i64, &'static str, Bytes),
}

#[async_trait]
impl Store for Cloud {
    async fn get(&self, key: &str) -> Result<Option<(String, Bytes)>> {
        if self
            .stuck
            .lock()
            .unwrap()
            .is_some_and(|part| key.contains(part))
        {
            std::future::pending::<()>().await;
        }
        let together = self.together.lock().unwrap().clone();
        if let Some(together) = together {
            together.wait().await;
        }
        if self
            .broken
            .lock()
            .unwrap()
            .is_some_and(|part| key.contains(part))
        {
            bail!("corrupt latest.json");
        }
        let objects = self.objects.lock().unwrap();
        Ok(objects
            .get(key)
            .map(|(tag, body)| (tag.to_string(), body.clone())))
    }

    async fn put(&self, key: &str, etag: Option<&str>, body: Bytes, _: &str) -> Result<Put> {
        self.puts.fetch_add(1, SeqCst);
        match self.before_put.lock().unwrap().take() {
            Some(Interference::Epoch(epoch)) => self.epoch.store(epoch, SeqCst),
            Some(Interference::Conflict) => return Ok(Put::Conflict),
            Some(Interference::Publish(epoch, key, body)) => {
                self.epoch.store(epoch, SeqCst);
                self.set(key, body);
            }
            None => {}
        }
        let held = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .map(|(tag, _)| tag.to_string());
        if held.as_deref() != etag {
            return Ok(Put::Exists);
        }
        self.set(key, body);
        Ok(Put::Done)
    }

    async fn epoch(&self) -> Result<i64> {
        Ok(self.epoch.load(SeqCst))
    }
}

impl Cloud {
    fn at_epoch(epoch: i64) -> Arc<Self> {
        let cloud = Self::default();
        cloud.epoch.store(epoch, SeqCst);
        Arc::new(cloud)
    }

    fn set(&self, key: &str, body: impl Into<Bytes>) {
        let mut objects = self.objects.lock().unwrap();
        let tag = objects.get(key).map_or(1, |(tag, _)| tag + 1);
        objects.insert(key.to_owned(), (tag, body.into()));
    }

    fn tag(&self, key: &str) -> usize {
        self.objects
            .lock()
            .unwrap()
            .get(key)
            .map_or(0, |(tag, _)| *tag)
    }

    fn view(&self, key: &str) -> Value {
        serde_json::from_slice(&self.objects.lock().unwrap()[key].1).unwrap()
    }

    fn live(&self) -> Value {
        let body = self.objects.lock().unwrap()[LIVE].1.clone();
        let mut text = String::new();
        GzDecoder::new(&body[..]).read_to_string(&mut text).unwrap();
        serde_json::from_str(&text).unwrap()
    }

    fn minutes(&self, tenant: &str) -> usize {
        let prefix = format!("portal/{tenant}/1m/");
        let objects = self.objects.lock().unwrap();
        objects
            .keys()
            .filter(|key| key.starts_with(&prefix))
            .count()
    }
}

struct Ready(Arc<Cloud>, AtomicUsize);

#[async_trait]
impl Connect for Ready {
    async fn connect(&self) -> Result<Arc<dyn Store>> {
        if self.1.load(SeqCst) > 0 {
            self.1.fetch_sub(1, SeqCst);
            bail!("profile unavailable");
        }
        Ok(self.0.clone())
    }
}

fn target(cloud: &Arc<Cloud>, failures: usize) -> Target {
    let connect = Ready(cloud.clone(), AtomicUsize::new(failures));
    Target::new(Box::new(connect), "portal/")
}

async fn upload(target: &mut Target, tenants: &[&str]) -> Result<Uploaded, bool> {
    let tenants: Vec<_> = tenants
        .iter()
        .map(|tenant| TenantView {
            tenant_id: (*tenant).to_owned(),
            minute: "2026-12-22T10:59:00+00:00".into(),
            assets: Vec::new(),
            generated_at: String::new(),
        })
        .collect();
    let deadline = Instant::now() + UPLOAD_TIMEOUT;
    let tenants: Vec<_> = tenants.iter().collect();
    let result = target.upload(&tenants, at("10:59:00"), deadline).await;
    result.map_err(|error| error.failed.is_some())
}

#[tokio::test]
async fn a_new_epoch_claims_a_newer_latest_object() {
    let cloud = Cloud::at_epoch(8);
    cloud.set(
        LATEST,
        r#"{"tenant_id":"tenant","epoch":7,"as_of":"2026-12-22T11:00:00Z"}"#,
    );
    let mut target = target(&cloud, 0);
    assert_eq!(
        upload(&mut target, &["tenant"]).await,
        Ok(Uploaded::Skipped)
    );
    let want = json!({"tenant_id": "tenant", "epoch": 8, "as_of": "2026-12-22T11:00:00Z"});
    assert_eq!((cloud.view(LATEST), cloud.tag(LATEST)), (want, 2));
    assert_eq!(cloud.tag(HISTORY), 0);
    cloud.set(LATEST, r#"{"epoch":9,"as_of":"2026-12-22T10:00:00Z"}"#);
    assert_eq!(
        upload(&mut target, &["tenant"]).await,
        Ok(Uploaded::Skipped)
    );
    cloud.set(LATEST, "{}");
    assert_eq!(upload(&mut target, &["tenant"]).await, Err(true));
    cloud.epoch.store(0, SeqCst);
    assert_eq!(
        upload(&mut target, &["tenant"]).await,
        Ok(Uploaded::Skipped)
    );
}

#[tokio::test]
async fn conditional_writes_survive_races() {
    let newer = r#"{"epoch":8,"as_of":"2026-12-22T10:59:00Z"}"#;
    for (interference, want, epoch, history) in [
        (Interference::Conflict, Uploaded::Ok, 7, 1),
        (Interference::Epoch(8), Uploaded::Skipped, 7, 0),
        (
            Interference::Publish(8, LATEST, newer.into()),
            Uploaded::Skipped,
            8,
            0,
        ),
    ] {
        let cloud = Cloud::at_epoch(7);
        *cloud.before_put.lock().unwrap() = Some(interference);
        assert_eq!(upload(&mut target(&cloud, 0), &["tenant"]).await, Ok(want));
        assert_eq!(cloud.view(LATEST)["epoch"], epoch);
        assert_eq!(cloud.tag(HISTORY), history);
    }
}

#[tokio::test(start_paused = true)]
async fn a_stuck_tenant_does_not_hold_the_others() {
    let cloud = Cloud::at_epoch(7);
    *cloud.stuck.lock().unwrap() = Some("/stuck/");
    *cloud.together.lock().unwrap() = Some(Arc::new(Barrier::new(7)));
    let names = ["stuck", "t1", "t2", "t3", "t4", "t5", "t6", "t7"];
    let started = Instant::now();
    assert_eq!(upload(&mut target(&cloud, 0), &names).await, Err(true));
    assert_eq!(started.elapsed().as_secs(), 4);
    for name in &names[1..] {
        assert_eq!(cloud.minutes(name), 1, "{name}");
    }
}

#[derive(Default)]
struct Rows {
    current: Vec<(&'static str, &'static str, f64, i64)>,
    tenants: Vec<&'static str>,
    queries: AtomicUsize,
    garage: AtomicUsize,
    garage_down: AtomicBool,
}

#[async_trait]
impl Summaries for Rows {
    async fn load(&self, _: DateTime<Utc>) -> Result<Vec<(String, Asset)>> {
        let asset = Asset {
            asset_id: "solar-1".into(),
            count: 60,
            avg_kw: 12.0,
            min_kw: 11.0,
            max_kw: 13.0,
            kind: "solar".into(),
            soc_pct: None,
        };
        let row = |tenant: &&str| ((*tenant).to_owned(), asset.clone());
        Ok(self.tenants.iter().map(row).collect())
    }
}

#[async_trait]
impl Readings for Rows {
    async fn current(&self) -> Result<Vec<Current>> {
        self.queries.fetch_add(1, SeqCst);
        let row = |(tenant, asset, kw, age): &(&str, &str, f64, i64)| Current {
            tenant_id: (*tenant).to_owned(),
            asset_id: (*asset).to_owned(),
            kw: *kw,
            at: at("11:00:00") - TimeDelta::seconds(*age),
            kind: asset.split('-').next().unwrap_or("solar").to_owned(),
        };
        Ok(self.current.iter().map(row).collect())
    }
}

#[async_trait]
impl Objects for Rows {
    async fn put(&self, _: &str, _: Source, _: u64, _: &str) -> Result<()> {
        if self.garage_down.load(SeqCst) {
            bail!("garage down");
        }
        self.garage.fetch_add(1, SeqCst);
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

fn publisher(
    cloud: &Arc<Cloud>,
    tenants: &[&'static str],
    garage: bool,
    failures: usize,
) -> (Arc<Rows>, Publisher, Metrics) {
    let rows = Arc::new(Rows {
        tenants: tenants.to_vec(),
        ..Rows::default()
    });
    let metrics = Metrics::new("portal-publisher", "one", "test").unwrap();
    let store = garage.then(|| rows.clone() as Arc<dyn Objects>);
    let publisher = Publisher::new(rows.clone(), store, "site-a/portal/", &metrics)
        .and_then(|publisher| publisher.with_aws(target(cloud, failures), &metrics));
    (rows, publisher.unwrap(), metrics)
}

fn minute(index: i64) -> DateTime<Utc> {
    at("11:01:15") + TimeDelta::minutes(index)
}

#[tokio::test]
async fn garage_success_does_not_depend_on_aws_and_missed_minutes_follow() {
    let cloud = Cloud::at_epoch(1);
    let (rows, mut publisher, metrics) = publisher(&cloud, &["tenant"], true, 1);
    let counter = "jammy_portal_aws_publish_total{";
    assert!(!metrics.render().unwrap().contains(counter));
    assert_eq!(publisher.publish(minute(0)).await, Outcome::Ok);
    assert_eq!((rows.garage.load(SeqCst), cloud.minutes("tenant")), (2, 0));
    assert_eq!(publisher.publish(minute(1)).await, Outcome::Ok);
    assert_eq!(cloud.minutes("tenant"), 2);
    rows.garage_down.store(true, SeqCst);
    for _ in 0..2 {
        assert_eq!(publisher.publish(minute(2)).await, Outcome::Error);
    }
    assert_eq!(cloud.minutes("tenant"), 3);
    let text = metrics.render().unwrap();
    for (result, count) in [("error", 1), ("ok", 4)] {
        let label = format!("result=\"{result}\"");
        let line = text
            .lines()
            .find(|line| line.starts_with(counter) && line.contains(&label));
        assert!(line.unwrap().ends_with(&format!(" {count}")), "{line:?}");
    }
}

#[tokio::test]
async fn aws_keeps_receiving_minutes_while_garage_is_down() {
    let cloud = Cloud::at_epoch(1);
    let (rows, mut publisher, _) = publisher(&cloud, &["tenant"], true, 0);
    rows.garage_down.store(true, SeqCst);
    for index in 0..3 {
        assert_eq!(publisher.publish(minute(index)).await, Outcome::Error);
    }
    assert_eq!(cloud.minutes("tenant"), 3);
    assert_eq!(cloud.view(LATEST)["as_of"], "2026-12-22T11:02:00Z");
    cloud.epoch.store(0, SeqCst);
    for index in 3..5 {
        assert_eq!(publisher.publish(minute(index)).await, Outcome::Error);
    }
    cloud.epoch.store(1, SeqCst);
    rows.garage_down.store(false, SeqCst);
    for _ in 0..2 {
        assert_eq!(publisher.publish(minute(4)).await, Outcome::Ok);
    }
    assert_eq!((cloud.minutes("tenant"), rows.garage.load(SeqCst)), (5, 4));
}

#[tokio::test]
async fn relay_serves_only_tenant_views() {
    let cloud = Cloud::at_epoch(0);
    cloud.set(LATEST, r#"{"tenant_id":"tenant"}"#);
    cloud.set(HISTORY, "{}");
    cloud.set(LIVE, "live");
    let connect = Ready(cloud.clone(), AtomicUsize::new(1));
    let router = Relay::new(Box::new(connect), "portal/").router();
    let get = async |path: &str| {
        let request = Request::get(path).body(Body::empty()).unwrap();
        router.clone().oneshot(request).await.unwrap()
    };
    let latest = "/views/tenant/latest.json";
    assert_eq!(get(latest).await.status(), 502);
    let reply = get(latest).await;
    assert_eq!(reply.status(), 200);
    let body = to_bytes(reply.into_body(), 1024).await.unwrap();
    assert_eq!(body, r#"{"tenant_id":"tenant"}"#);
    for (path, status) in [
        ("/views/tenant/1m/202612221059.json", 200),
        ("/views/tenant/1m/202612221100.json", 404),
        ("/views/other/latest.json", 404),
        ("/views/_live/now.json.gz", 404),
        ("/views/../portal/tenant/latest.json", 404),
        ("/views/%2e%2e/latest.json", 404),
        ("/views/tenant/1m/latest.json", 404),
    ] {
        assert_eq!(get(path).await.status(), status, "{path}");
    }
    *cloud.broken.lock().unwrap() = Some("tenant");
    assert_eq!(get(latest).await.status(), 502);
}

#[tokio::test]
async fn a_broken_tenant_blocks_only_itself() {
    for garage in [true, false] {
        let cloud = Cloud::at_epoch(1);
        *cloud.broken.lock().unwrap() = Some("/broken/");
        let (_, mut publisher, metrics) = publisher(&cloud, &["broken", "healthy"], garage, 0);
        for index in 0..3 {
            let want = if garage { Outcome::Ok } else { Outcome::Error };
            assert_eq!(publisher.publish(minute(index)).await, want);
        }
        assert_eq!((cloud.minutes("healthy"), cloud.minutes("broken")), (3, 0));
        let gauge = "jammy_portal_publish_last_minute_seconds{";
        assert_eq!(metrics.render().unwrap().contains(gauge), garage);
        *cloud.broken.lock().unwrap() = None;
        assert_eq!(publisher.publish(minute(3)).await, Outcome::Ok);
        assert_eq!((cloud.minutes("healthy"), cloud.minutes("broken")), (4, 4));
    }
}

fn live(cloud: &Arc<Cloud>, rows: Rows) -> (Arc<Rows>, Live) {
    let rows = Arc::new(rows);
    (rows.clone(), Live::new(rows, target(cloud, 0)))
}

#[tokio::test]
async fn live_writes_one_object_with_stale_marks() {
    let cloud = Cloud::at_epoch(0);
    let (rows, mut live) = live(
        &cloud,
        Rows {
            current: vec![
                ("tenant-a", "solar-1", 12.3456, 1),
                ("tenant-a", "solar-2", -4.0, 16),
                ("tenant-b", "solar-3", 7.0, 15),
            ],
            tenants: vec!["tenant-a"],
            ..Rows::default()
        },
    );
    assert_eq!(
        live.publish(at("11:00:00")).await.unwrap(),
        Uploaded::Skipped
    );
    assert_eq!((rows.queries.load(SeqCst), cloud.tag(LIVE)), (0, 0));
    cloud.epoch.store(7, SeqCst);
    assert_eq!(live.publish(at("11:00:00")).await.unwrap(), Uploaded::Ok);
    assert_eq!(
        cloud.live(),
        json!({
            "as_of": "2026-12-22T11:00:00Z", "epoch": 7, "minute": "2026-12-22T10:58:00+00:00",
            "summaries": {"tenant-a": [
                {"asset_id": "solar-1", "avg_kw": 12.0, "count": 60, "max_kw": 13.0, "min_kw": 11.0},
            ]},
            "tenants": {
                "tenant-a": [["solar-1", 12.35], ["solar-2", -4.0, 1]],
                "tenant-b": [["solar-3", 7.0]],
            },
        })
    );
}

#[tokio::test]
async fn live_never_regresses() {
    let cloud = Cloud::at_epoch(7);
    let (_, mut live) = live(&cloud, Rows::default());
    for (epoch, time, want, tag) in [
        (7, "11:00:00", Uploaded::Ok, 1),
        (7, "11:00:00", Uploaded::Skipped, 1),
        (7, "10:59:59", Uploaded::Skipped, 1),
        (7, "11:00:01", Uploaded::Ok, 2),
        (8, "10:59:00", Uploaded::Ok, 3),
        (7, "12:00:00", Uploaded::Skipped, 3),
    ] {
        cloud.epoch.store(epoch, SeqCst);
        assert_eq!(
            live.publish(at(time)).await.unwrap(),
            want,
            "{epoch} {time}"
        );
        assert_eq!(cloud.tag(LIVE), tag);
    }
    let newer = cloud.objects.lock().unwrap()[LIVE].1.clone();
    let cloud = Cloud::at_epoch(7);
    let (_, mut live) = self::live(&cloud, Rows::default());
    *cloud.before_put.lock().unwrap() = Some(Interference::Publish(7, LIVE, newer));
    assert_eq!(
        live.publish(at("12:00:00")).await.unwrap(),
        Uploaded::Skipped
    );
    assert_eq!(
        (cloud.live()["epoch"].as_i64(), cloud.tag(LIVE)),
        (Some(8), 1)
    );
}

#[tokio::test(start_paused = true)]
async fn live_keeps_ticking_after_a_stall() {
    let cloud = Cloud::at_epoch(7);
    *cloud.stuck.lock().unwrap() = Some("_live");
    let (_, mut live) = live(&cloud, Rows::default());
    let release = async {
        sleep(Duration::from_secs(6)).await;
        assert_eq!(cloud.tag(LIVE), 0);
        *cloud.stuck.lock().unwrap() = None;
        sleep(Duration::from_secs(10)).await;
        assert!(cloud.tag(LIVE) > 0);
    };
    let run = timeout(Duration::from_secs(17), live.run(Duration::from_secs(5)));
    let (stopped, ()) = tokio::join!(run, release);
    assert!(stopped.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_current_values_with_their_owner() {
    let database = Database::migrated().await;
    database
        .execute(
            "INSERT INTO jammy.assets VALUES ('b','team-1','solar',10), ('a','team-1','solar',10);
             INSERT INTO jammy.latest_state VALUES
                 ('a','solar',1.5,'2026-12-22T11:00:00Z',now()), ('b','solar',2,now(),now()),
                 ('unknown','solar',9,now(),now())",
        )
        .await;
    let rows = database.pool.current().await.unwrap();
    let ids: Vec<_> = rows
        .iter()
        .map(|row| (row.asset_id.as_str(), row.kw))
        .collect();
    assert_eq!(ids, [("a", 1.5), ("b", 2.0)]);
    assert_eq!(
        (rows[0].tenant_id.as_str(), rows[0].at),
        ("team-1", at("11:00:00"))
    );
}

#[tokio::test]
async fn aws_needs_a_profile_a_table_and_a_known_holder() {
    let settings = |profile: &str, table: &str, holder: &str| AwsSettings {
        bucket: "b".into(),
        region: "ap-northeast-2".into(),
        profile: profile.into(),
        table: table.into(),
        holder: holder.into(),
    };
    for (profile, table, holder) in [("", "t", "A"), ("p", "", "A"), ("p", "t", "C")] {
        let result = Aws::connect(&settings(profile, table, holder)).await;
        let message = "AWS portal publishing requires a profile, lease table and holder A or B";
        assert_eq!(result.err().unwrap().to_string(), message);
    }
    assert!(Aws::connect(&settings("p", "t", "B")).await.is_ok());
}

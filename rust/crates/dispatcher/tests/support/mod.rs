#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use async_trait::async_trait;
use axum::Router;
use axum::extract::Json;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use deadpool_postgres::Pool;
use dispatcher::dispatch::{Dispatcher, Options};
use dispatcher::leader::Leader;
use dispatcher::lease::{self, Clock, Item, Lease, Table};
use dispatcher::metrics::Instruments;
use jammy_common::httpclient;
use jammy_common::obs::Metrics;
use serde_json::Value;
use testkit::Database;
use tokio::sync::Semaphore;
use tokio_postgres::types::{FromSql, ToSql};

pub const FAR_FUTURE: i64 = 9_999_999_999;

pub async fn reset(database: &Database) {
    database
        .execute(
            "TRUNCATE jammy.assets, jammy.latest_state, jammy.incidents, jammy.instructions,
                jammy.commands, jammy.leader_generation, jammy.site_lease_state,
                jammy.compliance, jammy.curtailment_ranking, jammy.allocation_exclusions,
                jammy.control_events CASCADE;
             INSERT INTO jammy.assets VALUES ('solar-1','tenant-a','solar',100);
             INSERT INTO jammy.latest_state VALUES ('solar-1','solar',40,now(),now())",
        )
        .await;
}

pub async fn ranked_plants(database: &Database) {
    database
        .execute(
            "UPDATE jammy.latest_state SET primary_value = 10 WHERE routing_key = 'solar-1';
             INSERT INTO jammy.assets VALUES ('solar-2','tenant-a','solar',100),
                ('solar-3','tenant-a','solar',100), ('solar-4','tenant-a','solar',100);
             INSERT INTO jammy.latest_state VALUES
                ('solar-2','solar',20,now(),now()), ('solar-3','solar',30,now(),now())",
        )
        .await;
}

pub async fn many_assets(database: &Database, count: usize) {
    database
        .execute(&format!(
            "DELETE FROM jammy.latest_state; DELETE FROM jammy.assets;
             INSERT INTO jammy.assets SELECT 'solar-' || lpad(i::text, 3, '0'), 'tenant-a', 'solar', 100
                FROM generate_series(1, {count}) AS i;
             INSERT INTO jammy.latest_state
                SELECT asset_id, 'solar', 10, now(), now() FROM jammy.assets"
        ))
        .await;
}

pub async fn instruct(database: &Database, id: &str, target: &str, body: &str) {
    let client = database.pool.get().await.unwrap();
    client
        .execute(
            "INSERT INTO jammy.instructions
                (instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until,
                 status, source, received_at)
             VALUES ($1, $2, '', $3::text::numeric, now() - interval '5 minutes',
                now() + interval '10 minutes', 'accepted', 'https', clock_timestamp())",
            &[&id, &body.as_bytes(), &target],
        )
        .await
        .unwrap();
}

pub async fn one<T: for<'a> FromSql<'a>>(
    database: &Database,
    sql: &str,
    parameters: &[&(dyn ToSql + Sync)],
) -> T {
    let client = database.pool.get().await.unwrap();
    client.query_one(sql, parameters).await.unwrap().get(0)
}

pub async fn status(database: &Database, id: &str) -> String {
    let sql = "SELECT status FROM jammy.instructions WHERE instruction_id = $1";
    one(database, sql, &[&id]).await
}

pub async fn commands(database: &Database, id: &str) -> Vec<(String, String)> {
    let client = database.pool.get().await.unwrap();
    let sql = "SELECT command_id::text, status FROM jammy.commands
        WHERE instruction_id = $1 ORDER BY asset_id";
    let rows = client.query(sql, &[&id]).await.unwrap();
    rows.iter().map(|row| (row.get(0), row.get(1))).collect()
}

pub async fn events(database: &Database, kind: &str) -> Vec<Value> {
    let sql = "SELECT coalesce(json_agg(json_build_array(event_type, site_id, instruction_id,
            generation, epoch, data) ORDER BY seq), '[]')
        FROM jammy.control_events WHERE $1 = '' OR event_type = $1";
    match one(database, sql, &[&kind]).await {
        Value::Array(events) => events,
        other => panic!("{other}"),
    }
}

pub type Reply = Arc<dyn Fn(usize, &Value) -> (u16, Duration) + Send + Sync>;

pub struct Gateway {
    pub url: String,
    pub seen: Arc<Mutex<Vec<Value>>>,
    pub headers: Arc<Mutex<Vec<HeaderMap>>>,
    pub permits: Arc<Semaphore>,
}

impl Gateway {
    pub async fn new(
        reply: impl Fn(usize, &Value) -> (u16, Duration) + Send + Sync + 'static,
    ) -> Self {
        Self::with(reply, 10_000).await
    }

    pub async fn with(
        reply: impl Fn(usize, &Value) -> (u16, Duration) + Send + Sync + 'static,
        permits: usize,
    ) -> Self {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let headers = Arc::new(Mutex::new(Vec::new()));
        let permits = Arc::new(Semaphore::new(permits));
        let handler = {
            let (seen, headers, permits) = (seen.clone(), headers.clone(), permits.clone());
            let reply: Reply = Arc::new(reply);
            move |header: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(header["content-type"], "application/json");
                let number = {
                    let mut seen = seen.lock().unwrap();
                    seen.push(body.clone());
                    headers.lock().unwrap().push(header);
                    seen.len()
                };
                permits.acquire().await.unwrap().forget();
                let (status, delay) = reply(number, &body);
                tokio::time::sleep(delay).await;
                StatusCode::from_u16(status).unwrap()
            }
        };
        let router = Router::new().route("/v1/commands", post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self {
            url,
            seen,
            headers,
            permits,
        }
    }

    pub async fn ok() -> Self {
        Self::new(|_, _| (200, Duration::ZERO)).await
    }

    pub fn count(&self) -> usize {
        self.seen.lock().unwrap().len()
    }

    pub fn all(&self) -> Vec<Value> {
        self.seen.lock().unwrap().clone()
    }

    pub fn shares(&self, instruction: &str) -> Vec<String> {
        let mut shares: Vec<_> = self
            .all()
            .iter()
            .filter(|body| body["instruction_id"] == instruction)
            .map(|body| {
                let text = |name: &str| body[name].as_str().unwrap().to_owned();
                format!("{}={}", text("asset_id"), text("reduction_kw"))
            })
            .collect();
        shares.sort();
        shares
    }
}

pub fn options(url: &str) -> Options {
    Options {
        gateway_url: url.to_owned(),
        command_timeout: Duration::from_secs(10),
        state_max_age: Duration::from_secs(120),
        ranking: None,
        min_remaining: Duration::ZERO,
        control_events: false,
        site_id: "site-a".into(),
        clock: Arc::new(Instant::now),
    }
}

pub fn ranked(url: &str) -> Options {
    Options {
        ranking: Some(Duration::from_secs(900)),
        ..options(url)
    }
}

pub struct Rig {
    pub leader: Arc<Leader>,
    pub dispatcher: Arc<Dispatcher>,
    pub instruments: Instruments,
    pub metrics: Metrics,
}

pub fn rig(leader: &Arc<Leader>, lease: Option<Arc<Lease>>, options: Options) -> Rig {
    let metrics = Metrics::new("dispatcher", "test", "site-a").unwrap();
    let instruments = Instruments::new(&metrics).unwrap();
    let client = httpclient::new().unwrap();
    let dispatcher =
        Dispatcher::new(leader.clone(), lease, client, instruments.clone(), options).unwrap();
    Rig {
        leader: leader.clone(),
        dispatcher: Arc::new(dispatcher),
        instruments,
        metrics,
    }
}

pub fn candidate(pool: &Pool, holder: &str) -> Arc<Leader> {
    Arc::new(Leader::new(pool.clone(), "dispatcher", holder))
}

pub async fn leading(database: &Database) -> Arc<Leader> {
    let leader = candidate(&database.pool, "a");
    assert!(leader.try_acquire().await.unwrap().is_some());
    leader
}

#[derive(Clone)]
pub struct ManualClock {
    start: Instant,
    offset: Arc<AtomicU64>,
    pub calls: Arc<AtomicUsize>,
    pub jump_at: Arc<AtomicUsize>,
}

impl ManualClock {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
            offset: Arc::default(),
            calls: Arc::default(),
            jump_at: Arc::new(AtomicUsize::new(usize::MAX)),
        }
    }

    pub fn advance(&self, seconds: u64) {
        self.offset.fetch_add(seconds, Ordering::SeqCst);
    }

    pub fn clock(&self) -> Clock {
        let clock = self.clone();
        Arc::new(move || {
            let call = clock.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if call == clock.jump_at.load(Ordering::SeqCst) {
                clock.advance(10);
            }
            clock.start + Duration::from_secs(clock.offset.load(Ordering::SeqCst))
        })
    }
}

#[derive(Clone, Default)]
pub struct MemoryTable(pub Arc<TableState>);

#[derive(Default)]
pub struct TableState {
    pub item: Mutex<Option<Item>>,
    pub broken: Mutex<bool>,
    pub gate: Mutex<Option<Arc<Semaphore>>>,
    pub reads: AtomicUsize,
    pub renewals: AtomicUsize,
    pub taken_by: Mutex<Option<Item>>,
}

impl MemoryTable {
    pub fn held(holder: &str, epoch: i64, expires_at: i64) -> Self {
        let table = Self::default();
        table.put(holder, epoch, expires_at);
        table
    }

    pub fn put(&self, holder: &str, epoch: i64, expires_at: i64) {
        *self.0.item.lock().unwrap() = Some(Item {
            holder: Some(holder.to_owned()),
            epoch,
            expires_at,
        });
    }

    pub fn item(&self) -> Option<Item> {
        self.0.item.lock().unwrap().clone()
    }
}

#[async_trait]
impl Table for MemoryTable {
    async fn read(&self) -> Result<Option<Item>> {
        self.0.reads.fetch_add(1, Ordering::SeqCst);
        let gate = self.0.gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.acquire().await.unwrap().forget();
        }
        if *self.0.broken.lock().unwrap() {
            bail!("throttled");
        }
        let item = self.item();
        if let Some(taken) = self.0.taken_by.lock().unwrap().take() {
            *self.0.item.lock().unwrap() = Some(taken);
        }
        Ok(item)
    }

    async fn create(&self, holder: &str, expires_at: i64) -> Result<Option<i64>> {
        if self.item().is_some() {
            return Ok(None);
        }
        self.put(holder, 1, expires_at);
        Ok(Some(1))
    }

    async fn renew(&self, holder: &str, epoch: i64, expires_at: i64) -> Result<bool> {
        let matches = self
            .item()
            .is_some_and(|item| item.holder.as_deref() == Some(holder) && item.epoch == epoch);
        if matches {
            self.0.renewals.fetch_add(1, Ordering::SeqCst);
            self.put(holder, epoch, expires_at);
        }
        Ok(matches)
    }
}

pub fn lease_options(holder: &str, clock: &ManualClock) -> lease::Options {
    lease::Options {
        holder: holder.to_owned(),
        auto_acquire: true,
        ttl: Duration::from_secs(15),
        renew: Duration::from_secs(5),
        fence: Duration::from_secs(10),
        clock: clock.clock(),
    }
}

pub fn lease(table: &MemoryTable, holder: &str, clock: &ManualClock) -> Arc<Lease> {
    let options = lease_options(holder, clock);
    Arc::new(Lease::new(Box::new(table.clone()), options))
}

pub fn samples(metrics: &Metrics) -> HashMap<String, f64> {
    let text = metrics.render().unwrap();
    let lines = text.lines().filter(|line| !line.starts_with('#'));
    lines
        .filter_map(|line| line.rsplit_once(' '))
        .map(|(series, value)| {
            let (name, labels) = series.split_once('{').unwrap();
            let labels: Vec<_> = labels
                .trim_end_matches('}')
                .split(',')
                .filter(|label| {
                    let common = ["instance=", "service=", "site="];
                    !common.iter().any(|name| label.starts_with(name))
                })
                .collect();
            let series = match labels.join(",") {
                labels if labels.is_empty() => name.to_owned(),
                labels => format!("{name}{{{labels}}}"),
            };
            (series, value.parse().unwrap())
        })
        .collect()
}

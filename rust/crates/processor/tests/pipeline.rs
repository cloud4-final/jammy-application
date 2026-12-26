use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use async_nats::HeaderMap;
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::{self, stream};
use chrono::{DurationRound, TimeDelta, Utc};
use deadpool_postgres::Pool;
use futures::StreamExt;
use jammy_common::dbx::{self, Settings};
use jammy_common::pb;
use processor::fold::Event;
use processor::sourcedb;
use processor::sourcejs::{Delivery, Limits, Outcome, process};
use processor::store::{Batch, Committer, Store};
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
    for _ in 0..600 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out: {what}");
}

struct Env {
    pool: Pool,
    dsn: String,
    nats: String,
    client: async_nats::Client,
    js: jetstream::Context,
    _containers: [Container; 2],
}

impl Env {
    async fn start() -> Self {
        let (postgres, address) = launch(
            "5432",
            &[
                "-e",
                "POSTGRES_PASSWORD=test",
                "--tmpfs",
                "/var/lib/postgresql/data",
                "postgres:17.12-trixie",
            ],
        );
        let (broker, nats) = launch("4222", &["nats:2.15.3", "-js"]);
        let dsn = format!("postgres://postgres:test@{address}/postgres?sslmode=disable");
        let pool = Settings::parse(&dsn, 8).unwrap().open().unwrap();
        eventually("postgres", async || {
            dbx::ping(&pool, Duration::from_secs(1)).await
        })
        .await;
        let migrations = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../contracts/db/migrations/"
        );
        let client = pool.get().await.unwrap();
        for name in [
            "0001_init",
            "0002_direct_db_xid_cursor",
            "0003_site_lease_state",
            "0009_energy_profiles",
            "0011_processed_batch_source_evidence",
        ] {
            let sql = std::fs::read_to_string(format!("{migrations}{name}.up.sql")).unwrap();
            client.batch_execute(&sql).await.unwrap();
        }
        let nats = format!("nats://{nats}");
        let mut connected = None;
        eventually("nats", async || {
            connected = async_nats::connect(&nats).await.ok();
            connected.is_some()
        })
        .await;
        let client = connected.unwrap();
        let js = jetstream::new(client.clone());
        eventually("jetstream", async || js.query_account().await.is_ok()).await;
        Self {
            pool,
            dsn,
            nats,
            client,
            js,
            _containers: [postgres, broker],
        }
    }

    async fn number(&self, sql: &str) -> i64 {
        self.pool
            .get()
            .await
            .unwrap()
            .query_one(sql, &[])
            .await
            .unwrap()
            .get(0)
    }

    async fn counted(&self, key: &str) -> i64 {
        self.number(&format!(
            "SELECT COALESCE(sum(count), 0)::bigint FROM jammy.summary_1m WHERE routing_key = '{key}'"
        ))
        .await
    }

    async fn execute(&self, sql: &str) {
        self.pool
            .get()
            .await
            .unwrap()
            .batch_execute(sql)
            .await
            .unwrap();
    }

    async fn publish(&self, stream: &str, id: &str, key: &str, count: usize) -> bool {
        let now = Utc::now().timestamp_millis();
        let events = (0..count)
            .map(|index| pb::Event {
                event_id: format!("{id}-{index}"),
                routing_key: key.into(),
                profile: "synth-small".into(),
                schema_version: 1,
                event_time_unix_ms: now,
                ..Default::default()
            })
            .collect();
        let batch = pb::EventBatch {
            batch_id: id.into(),
            events,
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert("Nats-Msg-Id", id);
        headers.insert("Content-Type", "application/x-protobuf");
        headers.insert("Jammy-Received-At-Ms", now.to_string());
        let ack = self
            .js
            .publish_with_headers(
                format!("jammy.raw.{stream}"),
                headers,
                batch.encode_to_vec().into(),
            )
            .await
            .unwrap();
        ack.await.unwrap().duplicate
    }

    async fn setup(&self, id: &str, count: usize) -> PullConsumer {
        let config = stream::Config {
            name: id.into(),
            subjects: vec![format!("jammy.raw.{id}")],
            ..Default::default()
        };
        let stream = self.js.create_stream(config).await.unwrap();
        let config = pull::Config {
            durable_name: Some("processor".into()),
            ack_policy: AckPolicy::Explicit,
            ack_wait: Duration::from_secs(1),
            ..Default::default()
        };
        let consumer = stream.create_consumer(config).await.unwrap();
        self.publish(id, id, id, count).await;
        consumer
    }

    async fn process(&self, store: &impl Committer, deliveries: Vec<Delivery>) -> Outcome {
        let limits = Limits {
            max_deliver: 10,
            decode: 64 << 20,
            retry_budget: Duration::from_secs(60),
        };
        process(store, &self.client, deliveries, &limits).await
    }
}

async fn next(consumer: &PullConsumer) -> Delivery {
    let mut messages = consumer
        .batch()
        .max_messages(1)
        .expires(Duration::from_secs(15))
        .messages()
        .await
        .unwrap();
    messages.next().await.unwrap().unwrap().into()
}

fn event(key: &str, time: chrono::DateTime<Utc>, value: f64) -> Event {
    Event {
        profile: "synth-small".into(),
        routing_key: key.into(),
        time,
        value,
        soc_pct: None,
    }
}

fn batch(id: &str, events: Vec<Event>) -> Batch {
    Batch {
        id: id.into(),
        events,
        source_events_sha256: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipeline_contract() {
    let env = Env::start().await;
    let store = Arc::new(Store::new(
        env.pool.clone(),
        "processor",
        Duration::from_secs(24 * 3600),
        0.5,
    ));
    store.prepare().await.unwrap();
    store_semantics(&env, &store).await;
    tokio::join!(
        summary_matches_published(&env, &store),
        redelivery_counts_once(&env, &store),
        pool_wait_is_bounded(&env),
        direct_database_cursor(&env),
        resent_batch_counts_once(&env),
        fenced_process_waits(&env),
    );
    ack_only_after_commit(&env, &store).await;
    maintenance(&env).await;
}

async fn store_semantics(env: &Env, store: &Store) {
    let now = Utc::now();
    let minute = now.duration_trunc(TimeDelta::minutes(1)).unwrap();
    let batches = [
        batch("z-first", vec![event("order", now, 10.0)]),
        batch("a-second", vec![event("order", now, 20.0)]),
    ];
    store.commit(&batches).await.unwrap();
    store.flush_latest().await.unwrap();
    assert_eq!(
        env.number(
            "SELECT primary_value::bigint FROM jammy.latest_state WHERE routing_key='order'"
        )
        .await,
        10
    );

    let events = vec![
        event("drop", minute - TimeDelta::minutes(1), 100.0),
        event("drop", minute, 10.0),
    ];
    store
        .commit(&[batch("drop", events.clone())])
        .await
        .unwrap();
    store
        .commit(&[batch("drop-older", events[..1].to_vec())])
        .await
        .unwrap();
    let details: String = env
        .pool
        .get()
        .await
        .unwrap()
        .query_one(
            "SELECT details::text FROM jammy.incidents WHERE routing_key='drop'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let details: serde_json::Value = serde_json::from_str(&details).unwrap();
    assert_eq!(
        details,
        serde_json::json!({"last_mean": 10, "window_mean": 55, "ratio": 0.5})
    );

    let zeros = (0..5)
        .map(|n| event("zero", minute - TimeDelta::minutes(n), 0.0))
        .collect();
    store.commit(&[batch("zero", zeros)]).await.unwrap();
    assert_eq!(
        env.number("SELECT count(*) FROM jammy.incidents WHERE routing_key='zero'")
            .await,
        0
    );

    env.execute(
        "CREATE TABLE jammy.claim_order (sequence bigserial, batch_id text);
         CREATE FUNCTION jammy.record_claim_order() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO jammy.claim_order(batch_id) VALUES (NEW.batch_id); RETURN NEW; END $$;
         CREATE TRIGGER record_claim_order BEFORE INSERT ON jammy.processed_batches
         FOR EACH ROW EXECUTE FUNCTION jammy.record_claim_order()",
    )
    .await;
    let claims = [
        batch("sorted-z", vec![]),
        batch("sorted-a", vec![]),
        batch("sorted-z", vec![]),
    ];
    assert_eq!(store.commit(&claims).await.unwrap(), [false, false, true]);
    let order = "SELECT (string_agg(batch_id, ',' ORDER BY sequence) = 'sorted-a,sorted-z,sorted-z')::int::bigint FROM jammy.claim_order";
    assert_eq!(env.number(order).await, 1);
    env.execute("DROP TRIGGER record_claim_order ON jammy.processed_batches")
        .await;

    env.execute("INSERT INTO jammy.assets (asset_id, tenant_id, profile, capacity_kw) VALUES ('panel','tenant','solar',100)").await;
    store.refresh_assets().await.unwrap();
    let solar = Event {
        profile: "solar".into(),
        ..event("panel", now, 110.001)
    };
    store.commit(&[batch("panel", vec![solar])]).await.unwrap();
    let over =
        "SELECT (details = '{\"power_kw\": 110.001, \"capacity_kw\": 100}'::jsonb)::int::bigint
                FROM jammy.incidents WHERE routing_key='panel' AND kind='over_capacity'";
    assert_eq!(env.number(over).await, 1);

    let mut events = Vec::new();
    for (profile, key) in [("solar", "sun"), ("ess", "storage"), ("datacenter", "hall")] {
        for (minutes, value) in [(1, 10.0), (0, 0.5)] {
            events.push(Event {
                profile: profile.into(),
                soc_pct: (profile == "ess").then_some(62.5),
                ..event(key, now - TimeDelta::minutes(minutes), value)
            });
        }
    }
    store
        .commit(&[batch("energy-profiles", events)])
        .await
        .unwrap();
    store.flush_latest().await.unwrap();
    let drops = "SELECT count(*) FROM jammy.incidents WHERE kind='drop' AND routing_key IN ('sun','storage','hall')";
    assert_eq!(env.number(drops).await, 1);
    let charge = "SELECT count(*) FROM jammy.latest_state WHERE (routing_key='storage' AND soc_pct=62.5) OR (routing_key IN ('sun','hall') AND soc_pct IS NULL)";
    assert_eq!(env.number(charge).await, 3);
}

async fn summary_matches_published(env: &Env, store: &Store) {
    let consumer = env.setup("count", 10_000).await;
    let outcome = env.process(store, vec![next(&consumer).await]).await;
    assert!(outcome.error.is_none() && outcome.poison == 0);
    assert_eq!(env.counted("count").await, 10_000);
    store.flush_latest().await.unwrap();
    assert_eq!(
        env.number("SELECT count(*) FROM jammy.latest_state WHERE routing_key='count'")
            .await,
        1
    );
}

async fn redelivery_counts_once(env: &Env, store: &Store) {
    let consumer = env.setup("redelivery", 15).await;
    let first = next(&consumer).await;
    let second = next(&consumer).await;
    assert_eq!(second.position.as_ref().unwrap().delivered, 2);
    let outcome = env.process(store, vec![first, second]).await;
    assert_eq!(outcome.duplicates, [false, true]);
    assert_eq!(env.counted("redelivery").await, 15);
    assert_eq!(env.number("SELECT count(*) FROM jammy.processed_batches WHERE consumer='processor' AND batch_id='redelivery' AND source_event_count=15 AND source_events_sha256 ~ '^[a-f0-9]{64}$'").await, 1);
}

async fn pool_wait_is_bounded(env: &Env) {
    let pool = Settings::parse(&env.dsn, 1).unwrap().open().unwrap();
    let _held = pool.get().await.unwrap();
    let store = Store::new(pool, "processor", Duration::ZERO, 0.5);
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        store.commit(&[batch("wait", vec![])]),
    )
    .await;
    assert!(
        result
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("acquire timed out")
    );

    let pool = Settings::parse(&env.dsn, 1).unwrap().open().unwrap();
    let mut store = Store::new(pool, "stalled", Duration::ZERO, 0.5);
    store.commit(&[batch("warm", vec![])]).await.unwrap();
    store.tx_timeout = Duration::from_millis(500);
    let mut blocker = env.pool.get().await.unwrap();
    let lock = blocker.transaction().await.unwrap();
    lock.batch_execute(
        "INSERT INTO jammy.processed_batches (consumer, batch_id) VALUES ('stalled', 'held')",
    )
    .await
    .unwrap();
    let error = store.commit(&[batch("held", vec![])]).await.unwrap_err();
    assert!(
        error.to_string().contains("transaction timed out"),
        "{error:#}"
    );
    store.tx_timeout = Duration::from_secs(5);
    assert_eq!(
        store.commit(&[batch("after", vec![])]).await.unwrap(),
        [false]
    );
    lock.rollback().await.unwrap();
}

async fn direct_database_cursor(env: &Env) {
    let store = Store::new(
        env.pool.clone(),
        "direct",
        Duration::from_secs(24 * 3600),
        0.5,
    );
    store.prepare().await.unwrap();
    env.execute(
        "INSERT INTO jammy.raw_events (event_id, routing_key, profile, schema_version, event_time, ingest_id, primary_value, payload)
         SELECT 'direct-' || n, 'direct', 'synth-small', 1, now(), 'i', 1, '' FROM generate_series(1, 25) n",
    )
    .await;
    let mut total = 0;
    eventually("cursor drained", async || {
        let (count, received) = sourcedb::poll(&store, 10).await.unwrap();
        assert!(count <= 10 && (count == 0) == received.is_none());
        total += count;
        total >= 25
    })
    .await;
    assert_eq!((total, env.counted("direct").await), (25, 25));
    assert_eq!(sourcedb::poll(&store, 10).await.unwrap().0, 0);
}

struct Service {
    process: tokio::process::Child,
    ready: String,
}

impl Service {
    fn start(env: &Env, stream: &str, consumer: &str, extra: &[(&str, &str)]) -> Self {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let process = tokio::process::Command::new(env!("CARGO_BIN_EXE_processor"))
            .env_clear()
            .envs([
                ("PIPELINE_MODE", "jetstream"),
                ("SITE_ID", "fixture"),
                ("INSTANCE_ID", "one"),
                ("DATABASE_URL", &env.dsn),
                ("NATS_URL", &env.nats),
                ("NATS_STREAMS", stream),
                ("CONSUMER_NAME", consumer),
                ("ADMIN_PORT", &port.to_string()),
            ])
            .envs(extra.iter().copied())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self {
            process,
            ready: format!("http://127.0.0.1:{port}/readyz"),
        }
    }

    async fn ready(&self) -> bool {
        reqwest::get(&self.ready)
            .await
            .is_ok_and(|response| response.status() == 200)
    }

    async fn stop(self) -> String {
        let pid = self.process.id().unwrap().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .unwrap()
                .success()
        );
        let output = tokio::time::timeout(Duration::from_secs(20), self.process.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        let logs = String::from_utf8(output.stdout).unwrap();
        assert!(output.status.success(), "{logs}");
        logs
    }
}

async fn resent_batch_counts_once(env: &Env) {
    let config = stream::Config {
        name: "resend".into(),
        subjects: vec!["jammy.raw.resend".into()],
        duplicate_window: Duration::from_secs(1),
        ..Default::default()
    };
    env.js.create_stream(config).await.unwrap();
    assert!(!env.publish("resend", "resend", "resend", 1).await);
    eventually("second copy", async || {
        !env.publish("resend", "resend", "resend", 1).await
    })
    .await;
    let service = Service::start(env, "resend", "resender", &[]);
    let stream = env.js.get_stream("resend").await.unwrap();
    eventually("both acknowledged", async || {
        stream
            .consumer_info("resender")
            .await
            .is_ok_and(|info| info.ack_floor.stream_sequence == 2)
    })
    .await;
    assert_eq!(env.counted("resend").await, 1);
    let logs = service.stop().await;
    assert!(
        logs.contains("processor stopping") && !logs.contains("nats://"),
        "{logs}"
    );
    assert_eq!(
        env.number("SELECT count(*) FROM jammy.latest_state WHERE routing_key='resend'")
            .await,
        1
    );
}

async fn fenced_process_waits(env: &Env) {
    let config = stream::Config {
        name: "fence".into(),
        subjects: vec!["jammy.raw.fence".into()],
        ..Default::default()
    };
    let stream = env.js.create_stream(config).await.unwrap();
    let extra = [
        ("WRITE_FENCE", "true"),
        ("ACK_WAIT_SECONDS", "1"),
        ("PROCESSOR_MAX_DELIVER", "2"),
    ];
    let service = Service::start(env, "fence", "fenced", &extra);
    eventually("ready while fenced", async || service.ready().await).await;
    for index in 0..3 {
        env.publish("fence", &format!("fence-{index}"), "fence", 1)
            .await;
    }
    for _ in 0..30 {
        let delivered = stream
            .consumer_info("fenced")
            .await
            .map_or(0, |info| info.delivered.consumer_sequence);
        assert!(delivered == 0 && service.ready().await);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    env.execute(
        "INSERT INTO jammy.site_lease_state (site_id, holder, epoch, fenced, renewed_at)
         VALUES ('fixture', true, 1, false, clock_timestamp())",
    )
    .await;
    eventually("all acknowledged", async || {
        stream
            .consumer_info("fenced")
            .await
            .unwrap()
            .ack_floor
            .stream_sequence
            == 3
    })
    .await;
    assert_eq!(env.counted("fence").await, 3);
    service.stop().await;
}

async fn ack_only_after_commit(env: &Env, store: &Store) {
    let consumer = env.setup("rollback", 12).await;
    env.execute(
        "CREATE FUNCTION jammy.interrupt_processor() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$;
         CREATE CONSTRAINT TRIGGER interrupt_processor AFTER INSERT ON jammy.processed_batches
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION jammy.interrupt_processor()",
    )
    .await;
    let outcome = env.process(store, vec![next(&consumer).await]).await;
    assert!(outcome.commit_failed);
    env.execute("DROP TRIGGER interrupt_processor ON jammy.processed_batches")
        .await;
    assert_eq!(env.counted("rollback").await, 0);
    let again = next(&consumer).await;
    assert!(again.position.as_ref().unwrap().delivered >= 2);
    let outcome: Outcome = env.process(store, vec![again]).await;
    assert!(outcome.error.is_none());
    assert_eq!(env.counted("rollback").await, 12);
}

async fn maintenance(env: &Env) {
    env.execute(
        "INSERT INTO jammy.processed_batches (consumer, batch_id, processed_at)
         VALUES ('processor','old',now()-interval '25 hours'), ('ingest','old',now()-interval '25 hours'),
                ('processor','recent',now()-interval '23 hours')",
    )
    .await;
    let raw = "SELECT count(*) FROM pg_inherits WHERE inhparent = 'jammy.raw_events'::regclass";
    let hour = Utc::now().format("%Y%m%d%H");
    env.execute(&format!("DROP TABLE IF EXISTS jammy.raw_events_{hour}"))
        .await;
    let before = env.number(raw).await;
    let mut store = Store::new(
        env.pool.clone(),
        "processor",
        Duration::from_secs(72 * 3600),
        0.5,
    );
    store.summary_only = true;
    store.prepare().await.unwrap();
    assert_eq!(env.number(raw).await, before);
    let day = (Utc::now() - TimeDelta::hours(72)).format("%Y%m%d");
    assert_eq!(
        env.number(&format!(
            "SELECT count(to_regclass('jammy.summary_1m_{day}'))"
        ))
        .await,
        1
    );
    let kept = "SELECT count(*) FROM jammy.processed_batches WHERE batch_id IN ('old','recent')";
    assert_eq!(env.number(kept).await, 2);
}

type Case<'a> = (&'a [(&'a str, &'a str)], &'a str, &'a str, &'a str);

#[test]
fn rejects_invalid_environment() {
    let direct = [
        ("SITE_ID", "test"),
        ("PIPELINE_MODE", "direct-db"),
        ("DATABASE_URL", "postgres://localhost/test"),
    ];
    let stream = [
        ("SITE_ID", "test"),
        ("NATS_STREAMS", "raw-a1"),
        ("NATS_URL", "nats://localhost"),
        ("DATABASE_URL", "postgres://localhost/test"),
    ];
    let cases: [Case; 14] = [
        (&direct, "HTTP_PORT", "0", "HTTP_PORT"),
        (&direct, "ADMIN_PORT", "0", "ADMIN_PORT"),
        (&direct, "MAX_ACK_PENDING", "0", "invalid MAX_ACK_PENDING"),
        (
            &direct,
            "PROCESSOR_MAX_DELIVER",
            "0",
            "invalid PROCESSOR_MAX_DELIVER",
        ),
        (
            &direct,
            "ANOMALY_DROP_RATIO",
            "0",
            "invalid ANOMALY_DROP_RATIO",
        ),
        (
            &direct,
            "ANOMALY_DROP_RATIO",
            "NaN",
            "invalid ANOMALY_DROP_RATIO",
        ),
        (&direct, "CONSUMER_NAME", "", "CONSUMER_NAME is required"),
        (&direct, "DATABASE_URL", "", "DATABASE_URL is required"),
        (&direct, "DATABASE_URL", "://bad", "invalid DATABASE_URL"),
        (&stream, "NATS_STREAMS", "stream,", "invalid NATS_STREAMS: "),
        (
            &stream,
            "NATS_STREAMS",
            "raw-a1,raw-a1",
            "invalid NATS_STREAMS: ",
        ),
        (&stream, "NATS_URL", "", "NATS_URL is required"),
        (
            &stream,
            "NATS_URL",
            "nats://localhost,ws://localhost",
            "invalid NATS_URL",
        ),
        (
            &stream,
            "INGEST_MAX_DECOMPRESSED_BYTES",
            "0",
            "INGEST_MAX_DECOMPRESSED_BYTES",
        ),
    ];
    for (base, name, value, want) in cases {
        let output = Command::new(env!("CARGO_BIN_EXE_processor"))
            .env_clear()
            .env("INSTANCE_ID", "one")
            .envs(base.iter().copied())
            .env(name, value)
            .output()
            .unwrap();
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(
            output.status.code() == Some(1) && error.contains(want),
            "{name}={value}: {error}"
        );
    }
}

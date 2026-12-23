#[allow(dead_code)]
mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use instruction_api::api::Options;
use instruction_api::repo::{Repo, Store, StoreError, Submission};
use jammy_common::dbx;
use jammy_common::instruction::parse;
use jammy_common::leasefence::Fence;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use support::{Client, auth, body, unique};
use testkit::Database;

fn client(database: &Database, site: &str, events: bool) -> Client {
    Client::new(Arc::new(Repo::new(
        database.pool.clone(),
        site,
        events,
        None,
    )))
}

fn fenced(database: &Database, site: &str) -> Client {
    let fence = Fence::new(site, Duration::from_secs(10));
    Client::new(Arc::new(Repo::new(
        database.pool.clone(),
        site,
        true,
        Some(fence),
    )))
}

async fn count(database: &Database, ids: &[&str]) -> i64 {
    let client = database.pool.get().await.unwrap();
    let query = "SELECT count(*) FROM jammy.instructions WHERE instruction_id = ANY($1)";
    client.query_one(query, &[&ids]).await.unwrap().get(0)
}

fn lease(site: &str, epoch: i64) -> String {
    format!("INSERT INTO jammy.site_lease_state VALUES ('{site}', true, {epoch}, false, now())")
}

async fn stores_and_replays(database: &Database) {
    let api = client(database, "a", false);
    let data = body(json!({"instruction_id": "store-1"}));
    let first = api.post(&data, &[]).await;
    assert_eq!(
        (first.status, &first.json()["status"]),
        (202, &json!("accepted"))
    );
    let row = database
        .pool
        .get()
        .await
        .unwrap()
        .query_one(
            "UPDATE jammy.instructions SET status = 'dispatched' WHERE instruction_id = 'store-1'
             RETURNING body, source, lease_epoch, target_reduction_kw::text",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, Vec<u8>>(0), data);
    assert_eq!(
        (row.get::<_, &str>(1), row.get::<_, Option<i64>>(2)),
        ("https", None)
    );
    assert_eq!(row.get::<_, &str>(3), "12.500");
    let again = api.post(&data, &[]).await;
    let want = first.body.replace("accepted", "dispatched");
    assert_eq!((again.status, again.body), (200, want));
    let mut other = data;
    other.push(b'\n');
    api.post(&other, &[]).await.problem(409, "conflict");
}

async fn retries_return_the_first_instruction(database: &Database) {
    let (site_a, site_b) = (client(database, "a", false), client(database, "b", false));
    let key = [("Idempotency-Key", "retry-key")];
    let named = |id: &str| body(json!({"instruction_id": id}));
    assert_eq!(site_a.post(&named("first"), &key).await.status, 202);
    for site in [&site_a, &site_b] {
        let retry = site.post(&named("rebuilt"), &key).await;
        assert_eq!(
            (retry.status, &retry.json()["instruction_id"]),
            (200, &json!("first"))
        );
    }
    let repo = Repo::new(database.pool.clone(), "a", false, None);
    let other = Client::with(Arc::new(repo), auth("k2"), Options::default());
    let call = support::Call {
        key: "k2",
        headers: &key,
        ..Default::default()
    };
    assert_eq!(other.call(&named("other-key-id"), call).await.status, 202);
    assert_eq!(
        count(database, &["first", "rebuilt", "other-key-id"]).await,
        2
    );

    for round in 0..10 {
        let key = format!("race-{round}");
        let headers = [("Idempotency-Key", key.as_str())];
        let (one, two) = (named(&format!("{key}-a")), named(&format!("{key}-b")));
        let (one, two) = tokio::join!(site_a.post(&one, &headers), site_b.post(&two, &headers));
        let mut codes = [one.status, two.status];
        codes.sort_unstable();
        assert_eq!(codes, [200, 202]);
        assert_eq!(one.json()["instruction_id"], two.json()["instruction_id"]);
    }
}

async fn compares_lease_epochs(database: &Database) {
    database.execute(&lease("epoch-site", 2)).await;
    let api = client(database, "epoch-site", false);
    let data = body(json!({}));
    let epoch = |value| [("X-Jammy-Lease-Epoch", value)];
    api.post(&data, &epoch("1"))
        .await
        .problem(409, "stale_epoch");
    assert_eq!(api.post(&data, &epoch("2")).await.status, 202);
    assert_eq!(api.post(&data, &epoch("3")).await.status, 200);
    api.post(&data, &epoch("1"))
        .await
        .problem(409, "stale_epoch");
    let other = client(database, "no-lease-row", false);
    assert_eq!(other.post(&body(json!({})), &epoch("0")).await.status, 202);
}

async fn reads_commands(database: &Database) {
    let api = client(database, "a", false);
    api.post(&body(json!({"instruction_id": "status/한글 1"})), &[])
        .await;
    api.post(&body(json!({"instruction_id": "no-commands"})), &[])
        .await;
    for asset in ["solar-b", "solar-a"] {
        database
            .execute(&format!(
                "INSERT INTO jammy.commands (command_id, instruction_id, asset_id, reduction_kw, generation, epoch, status)
                 VALUES (gen_random_uuid(), 'status/한글 1', '{asset}', 2.5, 1, 0, 'pending')"
            ))
            .await;
    }
    let reply = api
        .get("/v1/instructions/status%2F%ED%95%9C%EA%B8%80%201")
        .await;
    let document = reply.json();
    assert_eq!(document["valid_from"], "2026-11-23T01:00:00+00:00");
    let commands = document["commands"].as_array().unwrap();
    let assets: Vec<_> = commands
        .iter()
        .map(|command| &command["asset_id"])
        .collect();
    assert_eq!(assets, ["solar-a", "solar-b"]);
    assert_eq!(commands[0]["reduction_kw"], "2.500");
    assert_eq!(commands[0]["sent_at"], Value::Null);
    let empty = api.get("/v1/instructions/no-commands").await;
    assert!(empty.body.ends_with(r#""commands":[]}"#));
    api.get("/v1/instructions/missing")
        .await
        .problem(404, "not_found");
}

async fn records_one_event_per_instruction(database: &Database) {
    let api = client(database, "a", true);
    let data = body(json!({"instruction_id": "event-1", "routing_keys": ["solar-1"]}));
    let epoch = [("X-Jammy-Lease-Epoch", "7")];
    assert_eq!(api.post(&data, &epoch).await.status, 202);
    assert_eq!(api.post(&data, &[]).await.status, 200);
    api.post(&body(json!({"instruction_id": "event-1"})), &[])
        .await
        .problem(409, "conflict");
    api.post(&body(json!({"instruction_id": "event-null"})), &[])
        .await;
    client(database, "a", false)
        .post(&body(json!({"instruction_id": "event-off"})), &[])
        .await;
    let rows = database
        .pool
        .get()
        .await
        .unwrap()
        .query(
            "SELECT instruction_id, event_type, site_id, epoch, data FROM jammy.control_events
             WHERE instruction_id LIKE 'event-%' ORDER BY seq",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, &str>(1), "instruction.received");
    assert_eq!(
        (rows[0].get::<_, &str>(2), rows[0].get::<_, Option<i64>>(3)),
        ("a", Some(7))
    );
    assert_eq!(
        rows[0].get::<_, Value>(4),
        json!({
            "status": "accepted", "source": "https", "target_reduction_kw": "12.500",
            "valid_from": "2026-11-23T01:00:00.000Z", "valid_until": "2026-11-23T02:00:00.000Z",
            "routing_keys": ["solar-1"], "body_sha256": hex::encode(Sha256::digest(&data)),
        })
    );
    assert_eq!(rows[1].get::<_, Value>(4)["routing_keys"], Value::Null);
}

async fn fences_writes(database: &Database) {
    let api = fenced(database, "fenced");
    let data = body(json!({"instruction_id": "fence-1"}));
    api.post(&data, &[]).await.problem(503, "unavailable");
    database.execute(&lease("fenced", 1)).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(api.post(&data, &[]).await.status, 202);
    let burst = (0..12).map(|_| {
        let (api, data) = (
            api.clone(),
            body(json!({"instruction_id": unique("burst")})),
        );
        async move { api.post(&data, &[]).await.status }
    });
    let statuses = futures::future::join_all(burst).await;
    assert!(statuses.iter().all(|status| *status == 202), "{statuses:?}");

    database.execute(&lease("lost", 1)).await;
    database
        .execute(
            "CREATE FUNCTION jammy.test_lose_lease() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF NEW.instruction_id = 'fence-lost' THEN
                     UPDATE jammy.site_lease_state SET fenced = true WHERE site_id = 'lost';
                 END IF;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER test_lose_lease AFTER INSERT ON jammy.instructions
                 FOR EACH ROW EXECUTE FUNCTION jammy.test_lose_lease()",
        )
        .await;
    let lost = fenced(database, "lost");
    lost.post(&body(json!({"instruction_id": "fence-lost"})), &[])
        .await
        .problem(503, "unavailable");
    assert_eq!(count(database, &["fence-1", "fence-lost"]).await, 1);
    let client = database.pool.get().await.unwrap();
    let query = "SELECT count(*) FROM jammy.control_events WHERE site_id = 'lost'";
    assert_eq!(
        client.query_one(query, &[]).await.unwrap().get::<_, i64>(0),
        0
    );
}

async fn bounds_a_blocked_write(database: &Database) {
    database.execute(&lease("blocked", 1)).await;
    let mut blocker = database.pool.get().await.unwrap();
    let hold = blocker.transaction().await.unwrap();
    hold.batch_execute("SELECT 1 FROM jammy.site_lease_state WHERE site_id = 'blocked' FOR UPDATE")
        .await
        .unwrap();
    let pool = dbx::Settings::parse(&database.url, 1)
        .unwrap()
        .open()
        .unwrap();
    let repo = Repo::new(pool, "blocked", false, None);
    let data = body(json!({"instruction_id": "blocked-1"}));
    let submission = Submission {
        instruction: parse(&data, &["instruction_id"]).unwrap(),
        body: data,
        lease_epoch: Some(1),
        key_id: "k".into(),
        idempotency_key: None,
    };
    let started = Instant::now();
    let result = repo.submit(submission).await;
    assert!(matches!(result, Err(StoreError::Failed(_))));
    let elapsed = started.elapsed().as_secs_f64();
    assert!((4.8..6.0).contains(&elapsed), "{elapsed}");
    let started = Instant::now();
    assert!(repo.detail("store-1").await.unwrap().is_some());
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[tokio::test(flavor = "multi_thread")]
async fn database_contract() {
    let database = Database::migrated().await;
    let database = &database;
    stores_and_replays(database).await;
    tokio::join!(
        retries_return_the_first_instruction(database),
        compares_lease_epochs(database),
        reads_commands(database),
        records_one_event_per_instruction(database),
        bounds_a_blocked_write(database),
    );
    fences_writes(database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn acquire_times_out() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "postgres://t@{}/t?sslmode=disable",
        listener.local_addr().unwrap()
    );
    let pool = dbx::Settings::parse(&url, 1).unwrap().open().unwrap();
    let repo = Repo::new(pool, "a", false, None);
    let started = Instant::now();
    assert!(repo.detail("x").await.is_err());
    let elapsed = started.elapsed().as_secs_f64();
    assert!((1.8..4.0).contains(&elapsed), "{elapsed}");
}

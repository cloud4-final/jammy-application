mod support;

use std::sync::Arc;
use std::time::Duration;

use ingest::server::Backend;
use ingest::sinkdb::Sink;
use jammy_common::dbx::{self, Settings};
use jammy_common::leasefence::Fence;
use support::*;

#[tokio::test]
async fn database_mode_copies_rows_and_honors_the_fence() {
    let (_container, address) = Container::run(
        "5432",
        &[
            "-e",
            "POSTGRES_PASSWORD=test",
            "--tmpfs",
            "/var/lib/postgresql/data",
            "postgres:17.12-trixie",
        ],
    );
    let url = format!("postgres://postgres:test@{address}/postgres?sslmode=disable");
    let pool = Settings::parse(&url, 4).unwrap().open().unwrap();
    eventually("postgres", async || {
        dbx::ping(&pool, Duration::from_secs(1)).await
    })
    .await;
    let client = pool.get().await.unwrap();
    let migrations = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../contracts/db/migrations/"
    );
    for name in ["0001_init.up.sql", "0003_site_lease_state.up.sql"] {
        let sql = std::fs::read_to_string(format!("{migrations}{name}")).unwrap();
        client.batch_execute(&sql).await.unwrap();
    }
    let max_past = Duration::from_secs(24 * 3600);
    let sink = Sink {
        pool: pool.clone(),
        max_past,
        fence: None,
    };
    sink.prepare().await.unwrap();
    let metrics = metrics();
    let open = intake(Arc::new(sink), &metrics);
    let batch = batch("batch-1", vec![event("event-1"), bad("")]);
    let (status, first) = send(&open, &batch).await;
    assert_eq!(
        (status, &first["accepted"], &first["duplicate"]),
        (202, &1.into(), &false.into())
    );
    let (_, second) = send(&open, &batch).await;
    assert_eq!(
        (
            &second["accepted"],
            &second["rejected"],
            &second["duplicate"]
        ),
        (&0.into(), &0.into(), &true.into())
    );
    let row = client
        .query_one(
            "SELECT (SELECT count(*) FROM jammy.raw_events), (SELECT count(*) FROM jammy.quarantine),
             (SELECT count(*) FROM jammy.processed_batches WHERE consumer = 'ingest')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            row.get::<_, i64>(0),
            row.get::<_, i64>(1),
            row.get::<_, i64>(2)
        ),
        (1, 1, 1)
    );

    client
        .batch_execute("INSERT INTO jammy.site_lease_state VALUES ('site-a', true, 1, true, now())")
        .await
        .unwrap();
    let fence = Some(Fence::new("site-a", Duration::from_secs(10)));
    let metrics = support::metrics();
    let guarded = intake(
        Arc::new(Sink {
            pool: pool.clone(),
            max_past,
            fence,
        }),
        &metrics,
    );
    let again = support::batch("batch-2", vec![event("event-2")]);
    assert_eq!(send(&guarded, &again).await.0, 503);
    client
        .batch_execute("UPDATE jammy.site_lease_state SET fenced = false")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(send(&guarded, &again).await.0, 202);
}

mod support;

use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use chrono::{TimeDelta, Utc};
use parquet::column::writer::ColumnWriter;
use parquet::data_type::ByteArray;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use replayer::reconcile::{Archived, Evidence, Verdict, archived_events, verdict};
use replayer::store::{self, Receipt};
use support::Fixture;
use testkit::Database;
use tokio_util::sync::CancellationToken;

fn write(path: &Path, ids: &[&str]) {
    let schema = "message row { OPTIONAL INT32 other; REQUIRED BYTE_ARRAY event_id (STRING); }";
    let schema = Arc::new(parse_message_type(schema).unwrap());
    let properties = Arc::new(WriterProperties::builder().build());
    let file = File::create(path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, properties).unwrap();
    for ids in ids.chunks(2) {
        let mut group = writer.next_row_group().unwrap();
        while let Some(mut column) = group.next_column().unwrap() {
            match column.untyped() {
                ColumnWriter::Int32ColumnWriter(column) => {
                    let levels = vec![0; ids.len()];
                    column.write_batch(&[], Some(&levels), None).unwrap();
                }
                ColumnWriter::ByteArrayColumnWriter(column) => {
                    let values: Vec<_> = ids.iter().map(|id| ByteArray::from(*id)).collect();
                    column.write_batch(&values, None, None).unwrap();
                }
                _ => unreachable!(),
            }
            column.close().unwrap();
        }
        group.close().unwrap();
    }
    writer.close().unwrap();
}

#[tokio::test]
async fn reports_every_batch() {
    let (fixture, database) = tokio::join!(Fixture::new(), Database::migrated());
    fixture.publish_now("ok", &["ok1", "ok2"]).await;
    fixture.publish_now("partial", &["p1", "p2"]).await;
    fixture.publish_now("old-claim", &["o1"]).await;
    fixture.publish_now("missing", &["m1"]).await;
    fixture.publish_now("gap", &["g1", "g2"]).await;
    fixture.publish_now("deleted", &["d1"]).await;
    let partial = ("partial".to_owned(), 1);
    fixture.ingest.lock().unwrap().reject.extend([partial]);
    let settings = fixture.settings(&[&fixture.up]);
    let mut replayer = fixture.open(&settings).await.unwrap();
    replayer.run(&CancellationToken::new()).await.unwrap();
    fixture.raw.delete_message(3).await.unwrap();
    fixture.publish_now("no-receipt", &["ok1"]).await;
    fixture.publish_now("old-claim-2", &["o1"]).await;
    let mut replayer = fixture.open(&settings).await.unwrap();
    let unposted = fixture
        .client
        .get_key_value("replay-receipts")
        .await
        .unwrap();
    replayer.run(&CancellationToken::new()).await.unwrap();
    unposted.delete("7").await.unwrap();
    database
        .execute(
            "INSERT INTO jammy.processed_batches (consumer, batch_id, processed_at) VALUES
            ('processor','ok',now()), ('processor','partial',now()), ('processor','gap',now()),
            ('processor','no-receipt',now()), ('processor','deleted',now()),
            ('processor','old-claim-2',now() - interval '1 hour'), ('other','missing',now())",
        )
        .await;
    let directory = tempfile::tempdir().unwrap();
    let nested = directory.path().join("site=a");
    std::fs::create_dir(&nested).unwrap();
    let ids = ["ok1", "ok2", "p1", "o1", "m1"];
    write(&directory.path().join("a.parquet"), &ids);
    write(&nested.join("b.parquet"), &["p2", "g1", "d1"]);
    std::fs::write(nested.join("note.txt"), "x").unwrap();
    let archived = archived_events(directory.path()).await.unwrap();
    assert_eq!(archived.len(), 8);
    let receipts = store::receipts(&fixture.client, "replay-receipts")
        .await
        .unwrap();
    let evidence = Evidence {
        stream: &fixture.raw,
        receipts: receipts.as_ref(),
        pool: &database.pool,
        consumer: "processor",
        archived: &archived,
    };
    let mut out = Vec::new();
    let bad = evidence.report(&mut out).await.unwrap();
    let text = String::from_utf8(out).unwrap();
    let rows: Vec<Vec<&str>> = text
        .lines()
        .map(|line| line.split('\t').collect())
        .collect();
    let sequences: Vec<_> = rows[..7].iter().map(|row| row[0]).collect();
    assert_eq!(sequences, ["1", "2", "4", "5", "6", "7", "8"], "{text}");
    let verdicts: HashMap<_, _> = rows[..7].iter().map(|row| (row[1], row[3])).collect();
    let expected = HashMap::from([
        ("ok", "OK"),
        ("partial", "UNVERIFIED"),
        ("missing", "MISSING"),
        ("gap", "MISSING"),
        ("deleted", "OK"),
        ("no-receipt", "UNVERIFIED"),
        ("old-claim-2", "UNVERIFIED"),
    ]);
    assert_eq!(verdicts, expected, "{text}");
    assert_eq!(rows[7], ["# total OK=2 MISSING=2 UNVERIFIED=3"]);
    assert_eq!((bad, fixture.messages().await), (5, 7));
    assert!(
        store::receipts(&fixture.client, "absent")
            .await
            .unwrap()
            .is_none()
    );
}

#[test]
fn judges_evidence() {
    let events = ["e1".to_owned(), "e2".to_owned()];
    let posted = Utc::now();
    let archive =
        |ids: &[&str]| -> Archived { ids.iter().map(|id| Box::from(id.as_bytes())).collect() };
    let receipt = |accepted| Receipt {
        posted_at_ms: posted.timestamp_millis(),
        accepted,
        ..Default::default()
    };
    let (full, all) = (receipt(Some(2)), archive(&["e1", "e2"]));
    let after = Some(posted + TimeDelta::seconds(1));
    let before = Some(posted - TimeDelta::hours(1));
    let duplicate = Receipt {
        duplicate: true,
        ..receipt(None)
    };
    for (receipt, claim, archived, expected) in [
        (Some(&full), after, &all, Verdict::Ok),
        (Some(&full), None, &all, Verdict::Missing),
        (Some(&full), after, &archive(&["e1"]), Verdict::Missing),
        (None, after, &all, Verdict::Unverified),
        (Some(&duplicate), after, &all, Verdict::Unverified),
        (Some(&receipt(Some(1))), after, &all, Verdict::Unverified),
        (Some(&full), before, &all, Verdict::Unverified),
    ] {
        let (verdict, reason) = verdict(&events, receipt, claim, archived);
        assert_eq!(verdict, expected, "{reason}");
    }
}

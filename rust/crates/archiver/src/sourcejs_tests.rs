use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

use tempfile::TempDir;

use super::*;
use crate::index::Document;
use crate::manifest::parse_stamp;
use crate::testing::{Memory, Recorded, delivery, directory, instruments, is_empty};

const HOUR_12: &str = "raw/profile=synth-small/dt=2026-11-23/hour=12/";
const HOUR_13: &str = "raw/profile=synth-small/dt=2026-11-23/hour=13/";

struct Fixture {
    archiver: Archiver,
    replies: Arc<Recorded>,
    stage: TempDir,
}

fn noon() -> DateTime<Utc> {
    parse_stamp("2026-11-23T12:00:00.000Z").unwrap()
}

fn minutes(count: i64) -> DateTime<Utc> {
    noon() + TimeDelta::minutes(count)
}

fn fixture(store: &Arc<Memory>) -> Fixture {
    prefixed(store, "")
}

fn prefixed(store: &Arc<Memory>, prefix: &str) -> Fixture {
    let stage = directory();
    let replies = Arc::new(Recorded::default());
    let archive = Archive::new(store.clone(), stage.path().to_owned(), 1, instruments());
    Fixture {
        archiver: Archiver::new(archive, replies.clone(), TimeDelta::minutes(10), prefix),
        replies,
        stage,
    }
}

fn held(deliveries: Vec<Delivery>) -> Vec<Held> {
    deliveries.into_iter().map(Held::from).collect()
}

impl Fixture {
    async fn flush(&self, deliveries: Vec<Delivery>) -> Result<()> {
        let result = self.archiver.flush(&held(deliveries)).await;
        assert!(is_empty(self.stage.path()));
        result
    }

    async fn archive(&self, ingest: &str, sequence: u64, minute: i64) {
        self.archive_on("raw-test", ingest, sequence, minute).await;
    }

    async fn archive_on(&self, stream: &str, ingest: &str, sequence: u64, minute: i64) {
        let at = minutes(minute);
        self.flush(vec![delivery(stream, ingest, sequence, at, &[at])])
            .await
            .unwrap();
    }

    async fn check(&self, ingest: &str, sequence: u64, minute: i64) {
        self.archiver.state.lock().await.next_stale = None;
        self.archive(ingest, sequence, minute).await;
    }

    fn seals(&self, result: &str) -> u64 {
        self.archiver
            .archive
            .instruments
            .seals
            .with_label_values(&[result])
            .get()
    }

    fn acked(&self) -> Vec<u64> {
        self.replies
            .verdicts()
            .into_iter()
            .filter(|(_, verdict)| *verdict == Verdict::Ack)
            .map(|(sequence, _)| sequence)
            .collect()
    }
}

fn seal(store: &Memory, key: &str) -> Option<Document> {
    store
        .read(key)
        .map(|data| serde_json::from_slice(&data).unwrap())
}

fn manifest(store: &Memory, object: &str) -> Manifest {
    serde_json::from_slice(&store.read(&manifest_key(object)).unwrap()).unwrap()
}

#[tokio::test]
async fn terminates_mismatch_and_archives_the_rest() {
    let store = Arc::new(Memory::default());
    let fixture = fixture(&store);
    let mut mismatch = delivery("raw-test", "a1", 1, noon(), &[noon()]);
    mismatch.headers.insert("Nats-Msg-Id", "other");
    let mut garbage = delivery("raw-test", "a1", 3, noon(), &[noon()]);
    garbage.payload = Bytes::from_static(b"\xff\xff");
    let valid = delivery("raw-test", "a1", 2, noon(), &[noon()]);
    fixture.flush(vec![mismatch, valid, garbage]).await.unwrap();
    assert_eq!(
        fixture.replies.verdicts(),
        [
            (1, Verdict::Terminate("")),
            (3, Verdict::Terminate("")),
            (2, Verdict::Ack)
        ]
    );
    assert_eq!(store.puts(&format!("{HOUR_12}a1-2-2.parquet")), 1);
}

#[tokio::test]
async fn redelivery_after_partial_failure_has_no_duplicate() {
    let store = Arc::new(Memory::default());
    let failed = AtomicBool::new(false);
    store.fail_with(move |key| {
        let hit = key.contains("/hour=13/") && key.ends_with(".parquet");
        (hit && !failed.swap(true, SeqCst)).then(|| anyhow!("s3 unavailable"))
    });
    let message = delivery("raw-test", "a1", 5, noon(), &[noon(), minutes(60)]);
    let first = fixture(&store);
    first.flush(vec![message.clone()]).await.unwrap_err();
    assert!(first.acked().is_empty());
    let second = fixture(&store);
    second.flush(vec![message]).await.unwrap();
    assert_eq!(second.acked(), [5]);
    for prefix in [HOUR_12, HOUR_13] {
        assert_eq!(store.puts(&format!("{prefix}a1-5-5.parquet")), 1);
    }
}

#[tokio::test]
async fn redelivery_after_seal_and_late_events() {
    let store = Arc::new(Memory::default());
    let first = fixture(&store);
    first.archive("a1", 1, 0).await;
    first.archive("a1", 2, 71).await;
    let sealed = seal(&store, &format!("{HOUR_12}_SEALED-a1.json")).unwrap();
    assert_eq!(sealed.files, [format!("{HOUR_12}a1-1-1.parquet")]);
    let restarted = fixture(&store);
    for fixture in [&restarted, &first] {
        fixture.archive("a1", 1, 0).await;
        assert_eq!(*fixture.acked().last().unwrap(), 1);
        assert!(store.written("raw-late/").is_empty());
    }
    for _ in 0..2 {
        first.archive("a1", 3, 5).await;
    }
    let late = format!("{}a1-3-3.parquet", HOUR_12.replace("raw/", "raw-late/"));
    assert_eq!(
        store.written("raw-late/"),
        [manifest_key(&late), late.clone()]
    );
    assert_eq!(store.puts(&late), 1);
}

#[tokio::test]
async fn groups_sequences_and_recovers_exact_coverage() {
    let store = Arc::new(Memory::default());
    let message = |sequence| delivery("raw-test", "a1", sequence, noon(), &[noon()]);
    let first = fixture(&store);
    first.flush(vec![message(3), message(1)]).await.unwrap();
    let object = format!("{HOUR_12}a1-1-3.parquet");
    let original = manifest(&store, &object);
    assert_eq!(original.sequence_ranges, [[1, 1], [3, 3]]);
    store.remove(&manifest_key(&object));
    let restarted = fixture(&store);
    restarted
        .flush(vec![message(3), message(2), message(1)])
        .await
        .unwrap();
    assert_eq!(manifest(&store, &object), original);
    assert_eq!(store.puts(&object), 1);
    assert_eq!(store.puts(&format!("{HOUR_12}a1-2-2.parquet")), 1);
    assert_eq!(store.written("raw/").len(), 4);
}

#[tokio::test]
async fn splits_around_an_object_without_coverage() {
    let store = Arc::new(Memory::default());
    let fixture = fixture(&store);
    let legacy = format!("{HOUR_12}a1-1-3.parquet");
    let old = Manifest {
        source: "jetstream".into(),
        stream: Some("raw-test".into()),
        first_seq: Some(1),
        last_seq: Some(3),
        schema_version: 1,
        max_event_time: "2026-11-23T12:00:00.000Z".into(),
        ..Manifest::default()
    };
    store.set(&legacy, "old");
    store.set(&manifest_key(&legacy), serde_json::to_vec(&old).unwrap());
    let messages = (1..=3)
        .map(|sequence| delivery("raw-test", "a1", sequence, noon(), &[noon()]))
        .collect();
    fixture.flush(messages).await.unwrap();
    assert_eq!(store.read(&legacy).unwrap(), "old");
    let rows: i64 = store
        .written("raw/")
        .iter()
        .filter(|key| key.ends_with(".parquet"))
        .map(|key| manifest(&store, key).rows)
        .sum();
    assert_eq!(rows, 3);
}

#[tokio::test]
async fn streams_share_the_index_without_losing_files() {
    let store = Arc::new(Memory::default());
    let fixture = fixture(&store);
    let write = |stream: &'static str, owner: &'static str, start: u64| {
        let archiver = &fixture.archiver;
        async move {
            for sequence in start..start + 10 {
                let at = minutes(sequence as i64 % 50);
                let message = delivery(stream, owner, sequence, at, &[at, at]);
                archiver.flush(&held(vec![message])).await.unwrap();
            }
        }
    };
    tokio::join!(
        write("raw-a1", "a1", 1),
        write("raw-a2", "a1", 101),
        write("raw-a3", "a2", 1)
    );
    fixture.archive_on("raw-a1", "a1", 50, 71).await;
    let sealed = seal(&store, &format!("{HOUR_12}_SEALED-a1.json")).unwrap();
    assert_eq!((sealed.files.len(), sealed.rows), (20, 40));
}

#[tokio::test]
async fn files_of_one_flush_are_written_concurrently() {
    struct Slow {
        memory: Memory,
        active: AtomicUsize,
        most: AtomicUsize,
    }
    #[async_trait]
    impl jammy_s3::Objects for Slow {
        async fn put(
            &self,
            key: &str,
            source: jammy_s3::Source,
            size: u64,
            media: &str,
        ) -> Result<()> {
            let active = self.active.fetch_add(1, SeqCst) + 1;
            self.most.fetch_max(active, SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            self.active.fetch_sub(1, SeqCst);
            self.memory.put(key, source, size, media).await
        }
        async fn get(&self, key: &str) -> Result<jammy_s3::Reader> {
            self.memory.get(key).await
        }
        async fn exists(&self, key: &str) -> Result<bool> {
            self.memory.exists(key).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<String>> {
            self.memory.list(prefix).await
        }
        async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<bool> {
            self.memory.put_if_absent(key, data).await
        }
    }
    let store = Arc::new(Slow {
        memory: Memory::default(),
        active: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
    });
    let stage = directory();
    let archive = Archive::new(store.clone(), stage.path().to_owned(), 1, instruments());
    let replies = Arc::new(Recorded::default());
    let archiver = Archiver::new(archive, replies, TimeDelta::hours(24), "");
    let hours: Vec<_> = (0..8).map(|hour| minutes(hour * 60)).collect();
    let message = delivery("raw-test", "a1", 1, noon(), &hours);
    archiver.flush(&held(vec![message])).await.unwrap();
    assert_eq!(store.most.load(SeqCst), WRITES_PER_FLUSH);
}

#[tokio::test]
async fn stale_owner_with_recovered_orphan_is_sealed() {
    let store = Arc::new(Memory::default());
    let first = fixture(&store);
    first.archive("a1", 1, 0).await;
    first.archive("a1", 2, 1).await;
    store.remove(&format!("{HOUR_12}a1-2-2.manifest.json"));
    let key = format!("{HOUR_12}_SEALED-a1.json");
    let restarted = fixture(&store);
    for (sequence, minute) in [(3, 30), (4, 75), (40, 85), (41, 85)] {
        restarted.check("a2", sequence, minute).await;
    }
    assert!(seal(&store, &key).is_none());
    restarted.check("a2", 42, 97).await;
    restarted.check("a2", 43, 97).await;
    let document = seal(&store, &key).unwrap();
    assert_eq!(
        document.files,
        [1, 2].map(|n| format!("{HOUR_12}a1-{n}-{n}.parquet"))
    );
    assert_eq!(document.watermark, "2026-11-23T12:01:00.000Z");
    assert_eq!((document.rows, restarted.seals("ok")), (2, 2));
    restarted.check("a1", 5, 2).await;
    restarted.check("a1", 6, 3).await;
    assert_eq!(store.puts(&key), 1);
    let late = HOUR_12.replace("raw/", "raw-late/");
    assert_eq!(store.puts(&format!("{late}a1-5-5.parquet")), 1);
}

#[tokio::test]
async fn live_owners_are_not_sealed() {
    let key = format!("{HOUR_12}_SEALED-a1.json");
    for (minute, sending) in [(69, false), (75, true)] {
        let store = Arc::new(Memory::default());
        let fixture = fixture(&store);
        fixture.archive("a1", 1, 0).await;
        if sending {
            let old = delivery("raw-test", "a1", 2, minutes(minute), &[noon()]);
            fixture.flush(vec![old]).await.unwrap();
        }
        fixture.check("a2", 3, minute).await;
        fixture.check("a2", 4, minute).await;
        assert!(seal(&store, &key).is_none(), "{minute} {sending}");
    }
    let store = Arc::new(Memory::default());
    let restarted = fixture(&store);
    restarted.check("a1", 1, 0).await;
    restarted.check("a2", 2, 75).await;
    restarted.check("a2", 3, 76).await;
    assert!(seal(&store, &key).is_none());
}

#[tokio::test]
async fn owner_of_an_unconsumed_stream_is_not_sealed() {
    let store = Arc::new(Memory::default());
    let other = fixture(&store);
    other.archive_on("raw-a2", "a1", 1, 0).await;
    let fixture = fixture(&store);
    fixture.check("a2", 2, 120).await;
    fixture.check("a2", 3, 120).await;
    fixture.check("a2", 4, 180).await;
    fixture.check("a2", 5, 180).await;
    assert!(seal(&store, &format!("{HOUR_12}_SEALED-a1.json")).is_none());
}

#[tokio::test]
async fn existing_seal_is_kept() {
    let store = Arc::new(Memory::default());
    let fixture = fixture(&store);
    fixture.archive("a1", 1, 0).await;
    let key = format!("{HOUR_12}_SEALED-a1.json");
    let existing = r#"{"files":["elsewhere.parquet"],"rows":7}"#;
    store.set(&key, existing);
    for (sequence, minute) in [(2, 75), (3, 76), (4, 88), (5, 89)] {
        fixture.check("a2", sequence, minute).await;
    }
    assert_eq!(store.read(&key).unwrap(), existing);
    assert_eq!((fixture.seals("conflict"), fixture.seals("ok")), (1, 0));
}

#[tokio::test]
async fn stale_seal_includes_files_of_another_process() {
    let store = Arc::new(Memory::default());
    let (old, current) = (fixture(&store), fixture(&store));
    old.archive("a1", 1, 0).await;
    current.archive("a2", 2, 1).await;
    old.archive("a1", 3, 2).await;
    for (sequence, minute) in [(4, 75), (5, 76), (6, 88), (7, 89)] {
        current.check("a2", sequence, minute).await;
    }
    let document = seal(&store, &format!("{HOUR_12}_SEALED-a1.json")).unwrap();
    assert_eq!((document.files.len(), document.rows), (2, 2));
}

#[tokio::test]
async fn replaced_owner_has_both_hours_sealed() {
    let store = Arc::new(Memory::default());
    let first = fixture(&store);
    for (sequence, minute) in [(1, 30), (2, 59), (3, 61), (4, 62)] {
        first.archive("a1", sequence, minute).await;
    }
    let rolled = fixture(&store);
    for (sequence, minute) in [(5, 75), (6, 76), (60, 88), (61, 89)] {
        rolled.check("a2", sequence, minute).await;
    }
    let sealed = |prefix: &str| {
        seal(&store, &format!("{prefix}_SEALED-a1.json")).map(|seal| (seal.files.len(), seal.rows))
    };
    assert_eq!((sealed(HOUR_12), sealed(HOUR_13)), (Some((2, 2)), None));
    rolled.check("a2", 7, 135).await;
    rolled.check("a2", 8, 136).await;
    assert_eq!(sealed(HOUR_13), Some((2, 2)));
}

#[tokio::test]
async fn site_a_stale_seal_records_owner_closure() {
    let store = Arc::new(Memory::default());
    let fixture = prefixed(&store, "jammy-a/");
    let mut sequence = 0;
    for (owner, minute) in [("a1", 0), ("a2", 75), ("a2", 76), ("a2", 88), ("a2", 89)] {
        sequence += 1;
        fixture.archiver.state.lock().await.next_stale = None;
        fixture.archive_on("raw-a1", owner, sequence, minute).await;
    }
    let document = seal(&store, &format!("jammy-a/{HOUR_12}_SEALED-a1.json")).unwrap();
    let closure = document.owner_closure.unwrap();
    assert_eq!(document.watermark, "2026-11-23T12:00:00.000Z");
    assert_eq!(
        (closure.owner.as_str(), closure.version, closure.lateness_ms),
        ("a1", 1, 600_000)
    );
    assert_eq!(closure.receive_grace_floor, "2026-11-23T13:15:00.000Z");
    assert_eq!(
        closure.archived_through_by_stream["raw-a1"],
        "2026-11-23T13:28:00.000Z"
    );
}

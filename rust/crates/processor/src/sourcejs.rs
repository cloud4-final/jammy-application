use std::time::Duration;

use anyhow::{Result, anyhow, ensure};
use chrono::{DateTime, Utc};
pub use jammy_common::delivery::{Delivery, Position, Replies, Verdict};
use jammy_common::{codec, gate, pb};
use rand::Rng;
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use crate::fold::Event;
use crate::store::{Batch, Committer, is_fenced};

const NAK_BASE: Duration = Duration::from_secs(2);
const NAK_MAX: Duration = Duration::from_secs(60);
const BLOCKING_DECODE_BYTES: usize = 1 << 20;

#[derive(Default, Debug)]
pub struct Outcome {
    pub duplicates: Vec<bool>,
    pub last_received: Option<DateTime<Utc>>,
    pub poison: u64,
    pub dead: u64,
    pub failed: u64,
    pub commit_failed: bool,
    pub error: Option<anyhow::Error>,
}

pub fn nak_backoff(delivered: u64) -> Duration {
    match delivered.max(1) {
        n @ 1..=5 => NAK_BASE * (1 << (n - 1)),
        _ => NAK_MAX,
    }
}

pub fn nak_delay(delivered: u64) -> Duration {
    nak_backoff(delivered).mul_f64(rand::rng().random_range(0.8..=1.2))
}

fn decode(delivery: &Delivery, limit: usize) -> Result<(Batch, DateTime<Utc>)> {
    let (batch, _) = codec::decode_batch(
        delivery.payload.clone(),
        delivery.header("Content-Type"),
        delivery.header("Content-Encoding"),
        limit,
        limit,
    )?;
    ensure!(
        batch.batch_id == delivery.header("Nats-Msg-Id"),
        "Nats-Msg-Id does not match batch_id"
    );
    let received = delivery
        .header("Jammy-Received-At-Ms")
        .parse()
        .ok()
        .and_then(DateTime::from_timestamp_millis)
        .ok_or_else(|| anyhow!("raw message is missing its receive time"))?;
    let source_events_sha256 = source_events_sha256(&batch.events);
    let mut events = Vec::with_capacity(batch.events.len());
    for event in batch.events {
        let value = gate::project_primary_value(&event)?;
        let soc_pct = gate::project_soc_pct(&event)?;
        events.push(Event {
            time: DateTime::from_timestamp_millis(event.event_time_unix_ms)
                .ok_or_else(|| anyhow!("event time out of range"))?,
            value,
            soc_pct,
            profile: event.profile,
            routing_key: event.routing_key,
        });
    }
    Ok((
        Batch {
            id: batch.batch_id,
            events,
            source_events_sha256,
        },
        received,
    ))
}

fn source_events_sha256(events: &[pb::Event]) -> Option<String> {
    if events.is_empty() {
        return None;
    }
    let mut entries: Vec<_> = events
        .iter()
        .map(|event| {
            format!(
                "{}:{}{:x}\n",
                event.event_id.len(),
                event.event_id,
                Sha256::digest(&event.payload)
            )
        })
        .collect();
    entries.sort_unstable();
    let mut digest = Sha256::new();
    for entry in entries {
        digest.update(entry.as_bytes());
    }
    Some(hex::encode(digest.finalize()))
}

async fn decode_all(
    deliveries: Vec<Delivery>,
    limit: usize,
) -> Result<Vec<(Delivery, Result<(Batch, DateTime<Utc>)>)>> {
    let bytes: usize = deliveries
        .iter()
        .map(|delivery| delivery.payload.len())
        .sum();
    let work = move || {
        deliveries
            .into_iter()
            .map(|delivery| {
                let decoded = decode(&delivery, limit);
                (delivery, decoded)
            })
            .collect()
    };
    if bytes > BLOCKING_DECODE_BYTES {
        Ok(tokio::task::spawn_blocking(work).await?)
    } else {
        Ok(work())
    }
}

pub struct Limits {
    pub max_deliver: u64,
    pub decode: usize,
    pub retry_budget: Duration,
}

async fn acknowledge(replies: &impl Replies, delivery: &Delivery, batch: &Batch) {
    if let Err(error) = replies.reply(delivery, Verdict::Ack).await {
        tracing::warn!(batch_id = batch.id, error = %error, "Processor message ack failed");
    }
}

pub async fn process(
    store: &impl Committer,
    replies: &impl Replies,
    deliveries: Vec<Delivery>,
    limits: &Limits,
) -> Outcome {
    let mut outcome = Outcome::default();
    let mut rejected = None;
    let mut rejected_count = 0;
    let (mut valid, mut batches, mut received) = (Vec::new(), Vec::new(), Vec::new());
    let decoded = match decode_all(deliveries, limits.decode).await {
        Ok(decoded) => decoded,
        Err(error) => {
            outcome.failed = 1;
            outcome.error = Some(error);
            return outcome;
        }
    };
    for (delivery, result) in decoded {
        match result {
            Ok((batch, at)) => {
                valid.push(delivery);
                batches.push(batch);
                received.push(at);
            }
            Err(error) => match replies.reply(&delivery, Verdict::Terminate("")).await {
                Ok(()) => {
                    outcome.poison += 1;
                    let position = delivery.position.as_ref();
                    tracing::warn!(
                        batch_id = delivery.header("Nats-Msg-Id"),
                        stream = position.map(|p| p.stream.as_str()),
                        stream_seq = position.map(|p| p.sequence),
                        error = format!("{error:#}"),
                        "Processor poison message terminated"
                    );
                }
                Err(term) => {
                    rejected = Some(error.context(term));
                    rejected_count += 1;
                }
            },
        }
    }
    outcome.failed = rejected_count;
    if valid.is_empty() {
        outcome.error = rejected;
        return outcome;
    }

    let budget = Instant::now() + limits.retry_budget;
    let mut error = match store.commit(&batches).await {
        Ok(duplicates) => {
            for (delivery, batch) in valid.iter().zip(&batches) {
                acknowledge(replies, delivery, batch).await;
            }
            outcome.duplicates = duplicates;
            outcome.last_received = received.last().copied();
            outcome.error = rejected;
            return outcome;
        }
        Err(error) => error,
    };

    let mut retry = valid.len() > 1 && !is_fenced(&error);
    let mut fenced = is_fenced(&error);
    let mut all_recovered = true;
    for (index, delivery) in valid.iter().enumerate() {
        let mut judged = valid.len() == 1;
        if retry && Instant::now() < budget {
            let one = &batches[index..=index];
            let result = tokio::time::timeout_at(budget, store.commit(one))
                .await
                .unwrap_or_else(|_| Err(anyhow!("commit retry budget exceeded")));
            match result {
                Ok(duplicates) => {
                    outcome.duplicates.extend(duplicates);
                    outcome.last_received = Some(received[index]);
                    acknowledge(replies, delivery, &one[0]).await;
                    continue;
                }
                Err(retried) => {
                    judged = Instant::now() < budget;
                    if is_fenced(&retried) {
                        retry = false;
                        fenced = true;
                        error = retried;
                    } else if all_recovered {
                        error = retried;
                    }
                }
            }
        }
        all_recovered = false;
        let last = delivery
            .position
            .as_ref()
            .filter(|p| p.delivered >= limits.max_deliver);
        if let (true, false, Some(position)) = (judged, fenced, last) {
            outcome.dead += 1;
            if let Err(term) = replies
                .reply(delivery, Verdict::Terminate("max_deliver"))
                .await
            {
                tracing::warn!(
                    stream = position.stream,
                    stream_seq = position.sequence,
                    error = %term,
                    "Processor message terminate failed"
                );
            }
            tracing::error!(
                stream = position.stream,
                stream_seq = position.sequence,
                num_delivered = position.delivered,
                batch_id = batches[index].id,
                error = format!("{error:#}"),
                "Processor message reached max deliveries"
            );
        } else {
            outcome.failed += 1;
            let delivered = delivery.position.as_ref().map_or(1, |p| p.delivered);
            let _ = replies
                .reply(delivery, Verdict::Retry(nak_delay(delivered)))
                .await;
        }
    }
    if all_recovered {
        outcome.error = rejected;
    } else {
        outcome.commit_failed = true;
        outcome.error = Some(error);
    }
    outcome
}

#[cfg(test)]
mod tests {
    use async_nats::HeaderMap;
    use async_trait::async_trait;
    use bytes::Bytes;

    use super::*;
    use jammy_common::leasefence::FenceError;
    use prost::Message;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn source_digest_matches_the_archive_verifier() {
        let first = pb::Event {
            event_id: "a".to_owned(),
            payload: Bytes::from_static(b"power"),
            ..Default::default()
        };
        let second = pb::Event {
            event_id: "id-2".to_owned(),
            payload: Bytes::from_static(b"load"),
            ..Default::default()
        };
        let digest = "44dc243c72ac74b464fdd6825fae0c2677c9b65d8da7d64a9c163e866a43dc53";
        assert_eq!(
            source_events_sha256(&[first.clone(), second.clone()]).as_deref(),
            Some(digest)
        );
        assert_eq!(
            source_events_sha256(&[second, first.clone()]).as_deref(),
            Some(digest)
        );
        assert_ne!(source_events_sha256(&[first]).as_deref(), Some(digest));
        assert_eq!(source_events_sha256(&[]), None);
    }

    enum Mode {
        Succeed,
        Fail,
        Fenced,
        FailOnly(&'static str),
        Hang(Duration),
    }

    struct Fake {
        mode: Mode,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl Committer for Fake {
        async fn commit(&self, batches: &[Batch]) -> Result<Vec<bool>> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            match self.mode {
                Mode::Fail => return Err(anyhow!("db unavailable")),
                Mode::Fenced => {
                    return Err(anyhow::Error::from(FenceError::Fenced).context("commit"));
                }
                Mode::FailOnly(id) if batches.iter().any(|batch| batch.id == id) => {
                    return Err(anyhow!("batch constraint violation"));
                }
                Mode::Hang(first) => {
                    let wait = if call == 0 {
                        first
                    } else {
                        Duration::from_secs(5)
                    };
                    tokio::time::sleep(wait).await;
                    return Err(anyhow!("timed out"));
                }
                _ => {}
            }
            Ok(vec![false; batches.len()])
        }
    }

    #[derive(Default)]
    struct Recorded(Mutex<Vec<(String, Verdict)>>);

    #[async_trait]
    impl Replies for Recorded {
        async fn reply(&self, delivery: &Delivery, verdict: Verdict) -> Result<()> {
            let id = delivery.header("Nats-Msg-Id").to_owned();
            self.0.lock().unwrap().push((id, verdict));
            Ok(())
        }
    }

    fn delivery(id: &str, delivered: u64, received: &str) -> Delivery {
        let event = pb::Event {
            profile: "synth-small".into(),
            routing_key: "a".into(),
            ..Default::default()
        };
        let batch = pb::EventBatch {
            batch_id: id.into(),
            events: vec![event],
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert("Content-Type", "application/x-protobuf");
        headers.insert("Nats-Msg-Id", id);
        headers.insert("Jammy-Received-At-Ms", received);
        Delivery {
            payload: batch.encode_to_vec().into(),
            headers,
            position: Some(Position {
                stream: "raw-a1".into(),
                sequence: 7,
                delivered,
            }),
            reply: None,
        }
    }

    async fn run(
        mode: Mode,
        deliveries: Vec<Delivery>,
    ) -> (Outcome, Vec<(String, Verdict)>, usize) {
        let store = Fake {
            mode,
            calls: AtomicUsize::new(0),
        };
        let replies = Recorded::default();
        let limits = Limits {
            max_deliver: 10,
            decode: 64 << 20,
            retry_budget: Duration::from_secs(1),
        };
        let outcome = process(&store, &replies, deliveries, &limits).await;
        (
            outcome,
            replies.0.into_inner().unwrap(),
            store.calls.into_inner(),
        )
    }

    fn retried(verdict: Verdict, low: f64, high: f64) -> bool {
        matches!(verdict, Verdict::Retry(delay) if (low..=high).contains(&delay.as_secs_f64()))
    }

    #[test]
    fn backoff_schedule_matches_go() {
        for (index, seconds) in [2, 4, 8, 16, 32, 60, 60, 60].into_iter().enumerate() {
            assert_eq!(nak_backoff(index as u64 + 1).as_secs(), seconds);
        }
        assert_eq!(
            (nak_backoff(0).as_secs(), nak_backoff(u64::MAX).as_secs()),
            (2, 60)
        );
    }

    #[tokio::test]
    async fn terminates_undecodable_and_mismatched_batches_without_database() {
        let mut broken = delivery("a", 1, "100");
        broken.payload = Bytes::from_static(&[0xff]);
        let mut renamed = delivery("b", 1, "100");
        renamed.headers.insert("Nats-Msg-Id", "different");
        let unreceived = delivery("c", 1, "");
        let (outcome, replies, calls) = run(Mode::Fail, vec![broken, renamed, unreceived]).await;
        assert!(outcome.error.is_none() && outcome.poison == 3 && calls == 0);
        assert!(
            replies
                .iter()
                .all(|reply| reply.1 == Verdict::Terminate(""))
        );
    }

    #[tokio::test]
    async fn acknowledges_after_commit_and_reports_last_receive_time() {
        let (outcome, replies, _) = run(
            Mode::Succeed,
            vec![delivery("a", 1, "200"), delivery("b", 1, "100")],
        )
        .await;
        assert_eq!(outcome.duplicates, [false, false]);
        assert_eq!(outcome.last_received.unwrap().timestamp_millis(), 100);
        assert!(replies.iter().all(|reply| reply.1 == Verdict::Ack));
    }

    #[tokio::test]
    async fn retries_with_backoff_then_dead_letters() {
        let (outcome, replies, _) = run(Mode::Fail, vec![delivery("a", 3, "1")]).await;
        assert!(outcome.commit_failed && outcome.failed == 1 && retried(replies[0].1, 6.4, 9.6));
        let mut unknown = delivery("a", 0, "1");
        unknown.position = None;
        let (_, replies, _) = run(Mode::Fail, vec![unknown]).await;
        assert!(retried(replies[0].1, 1.6, 2.4));
        let (outcome, replies, _) = run(Mode::Fail, vec![delivery("a", 10, "1")]).await;
        assert!(outcome.commit_failed && outcome.failed == 0 && outcome.dead == 1);
        assert_eq!(replies[0].1, Verdict::Terminate("max_deliver"));
    }

    #[tokio::test]
    async fn fenced_worker_never_dead_letters() {
        let (outcome, replies, calls) = run(
            Mode::Fenced,
            vec![delivery("a", 10, "1"), delivery("b", 10, "1")],
        )
        .await;
        assert!(is_fenced(outcome.error.as_ref().unwrap()) && outcome.commit_failed);
        assert_eq!((outcome.failed, outcome.dead, calls), (2, 0, 1));
        assert!(
            replies
                .iter()
                .all(|reply| matches!(reply.1, Verdict::Retry(_)))
        );
    }

    #[tokio::test]
    async fn isolates_the_failing_batch() {
        for (delivered, dead) in [(9, 0), (10, 1)] {
            let deliveries = vec![
                delivery("bad", delivered, "100"),
                delivery("good", 10, "101"),
            ];
            let (outcome, replies, calls) = run(Mode::FailOnly("bad"), deliveries).await;
            assert!(outcome.commit_failed);
            assert_eq!((outcome.dead, outcome.failed, calls), (dead, 1 - dead, 3));
            assert_eq!(outcome.duplicates, [false]);
            assert_eq!(outcome.last_received.unwrap().timestamp_millis(), 101);
            assert_eq!(
                matches!(replies[0].1, Verdict::Terminate("max_deliver")),
                dead == 1
            );
            assert_eq!(replies[1], ("good".to_owned(), Verdict::Ack));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_database_stays_within_the_retry_budget() {
        let start = Instant::now();
        let deliveries = (0..8).map(|n| delivery(&n.to_string(), 10, "1")).collect();
        let (outcome, replies, calls) =
            run(Mode::Hang(Duration::from_millis(100)), deliveries).await;
        assert!(start.elapsed() <= Duration::from_secs(1));
        assert_eq!(
            (outcome.dead, outcome.failed, replies.len(), calls),
            (0, 8, 8, 2)
        );
    }
}

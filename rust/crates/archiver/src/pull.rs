use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Result, anyhow};
use async_nats::jetstream::consumer::PullConsumer;
use async_nats::jetstream::consumer::pull::Batch;
use async_trait::async_trait;
use futures::StreamExt;
use jammy_common::delivery::{Delivery, Replies, Verdict};
use rand::Rng;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_util::sync::CancellationToken;

use crate::classify::{permanent, retry_reason};
use crate::instruments::Instruments;

const FETCH_COUNT: usize = 64;
const FETCH_WAIT: Duration = Duration::from_secs(1);
const IDLE_WAIT: Duration = Duration::from_millis(200);
pub const RETRY_WAIT: Duration = Duration::from_secs(1);
const FLUSH_ATTEMPTS: u32 = 3;
const NAK_BASE: Duration = Duration::from_secs(5);
const NAK_MAX: Duration = Duration::from_secs(60);
const PERMANENT_REASON: &str = "permanent_error";

pub struct Held {
    pub delivery: Delivery,
    settled: AtomicBool,
}

impl From<Delivery> for Held {
    fn from(delivery: Delivery) -> Self {
        Self {
            delivery,
            settled: AtomicBool::new(false),
        }
    }
}

impl Held {
    pub fn settled(&self) -> bool {
        self.settled.load(Ordering::Relaxed)
    }

    pub async fn settle(&self, replies: &dyn Replies, verdict: Verdict) -> Result<()> {
        if self.settled() {
            return Ok(());
        }
        replies.reply(&self.delivery, verdict).await?;
        self.settled.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn position(&self) -> (&str, u64, u64) {
        self.delivery
            .position
            .as_ref()
            .map_or(("", 0, 1), |position| {
                (&position.stream, position.sequence, position.delivered)
            })
    }
}

#[async_trait]
pub trait Source: Send {
    async fn pull(&mut self, wait: Duration) -> Result<()>;
    async fn next(&mut self) -> Option<Result<Delivery>>;
}

pub struct Subscription {
    consumer: PullConsumer,
    batch: Option<Batch>,
}

impl Subscription {
    pub fn new(consumer: PullConsumer) -> Self {
        Self {
            consumer,
            batch: None,
        }
    }
}

#[async_trait]
impl Source for Subscription {
    async fn pull(&mut self, wait: Duration) -> Result<()> {
        let batch = self
            .consumer
            .batch()
            .max_messages(FETCH_COUNT)
            .expires(wait)
            .messages()
            .await?;
        self.batch = Some(batch);
        Ok(())
    }

    async fn next(&mut self) -> Option<Result<Delivery>> {
        let message = self.batch.as_mut()?.next().await?;
        Some(
            message
                .map(Delivery::from)
                .map_err(|error| anyhow!("{error}")),
        )
    }
}

#[async_trait]
pub trait Flusher: Send + Sync {
    async fn flush(&self, messages: &[Held]) -> Result<()>;
}

pub struct Limits {
    pub flush_bytes: usize,
    pub interval: Duration,
    pub ack_wait: Duration,
    pub drain: Duration,
}

pub struct Worker<'a> {
    pub flusher: &'a dyn Flusher,
    pub replies: &'a dyn Replies,
    pub limits: Limits,
    pub instruments: &'a Instruments,
    pub stop: &'a CancellationToken,
}

#[derive(Default)]
struct Pending {
    messages: Vec<Held>,
    positions: HashMap<u64, usize>,
    size: usize,
    deadline: Option<Instant>,
}

enum Ended {
    Committed,
    Permanent(anyhow::Error),
    Transient(anyhow::Error),
}

pub async fn pause(stop: &CancellationToken, delay: Duration) -> bool {
    timeout(delay, stop.cancelled()).await.is_err()
}

pub fn nak_delay(delivered: u64) -> Duration {
    let base = match delivered.max(1) {
        n @ 1..=4 => NAK_BASE * (1 << (n - 1)),
        _ => NAK_MAX,
    };
    base.mul_f64(rand::rng().random_range(0.8..=1.2))
}

pub async fn keep_alive(replies: &dyn Replies, messages: &[Held], ack_wait: Duration) {
    let every = (ack_wait / 2).max(Duration::from_millis(250));
    loop {
        for message in messages.iter().filter(|message| !message.settled()) {
            let _ = replies.reply(&message.delivery, Verdict::Progress).await;
        }
        sleep(every).await;
    }
}

impl Worker<'_> {
    async fn attempts(&self, messages: &[Held], drain: &CancellationToken) -> Result<Ended> {
        let mut attempt = 1;
        loop {
            let error = tokio::select! {
                result = self.flusher.flush(messages) => match result {
                    Ok(()) => return Ok(Ended::Committed),
                    Err(error) => error,
                },
                () = drain.cancelled() => return Err(anyhow!("archive drain deadline exceeded")),
            };
            if !self.stop.is_cancelled() {
                if permanent(&error) {
                    return Ok(Ended::Permanent(error));
                }
                if attempt >= FLUSH_ATTEMPTS {
                    return Ok(Ended::Transient(error));
                }
                if pause(self.stop, RETRY_WAIT * attempt).await {
                    attempt += 1;
                    continue;
                }
            }
            if self.limits.drain.is_zero() || !pause(drain, RETRY_WAIT).await {
                return Err(error);
            }
            attempt += 1;
        }
    }

    async fn write(&self, pending: &mut Pending, drain: &CancellationToken) -> Result<()> {
        if pending.messages.is_empty() {
            return Ok(());
        }
        let ended = tokio::select! {
            ended = self.attempts(&pending.messages, drain) => ended?,
            () = keep_alive(self.replies, &pending.messages, self.limits.ack_wait) => {
                return Err(anyhow!("ack deadline keeper stopped"));
            }
        };
        match ended {
            Ended::Committed => {}
            Ended::Permanent(error) => self.terminate(&pending.messages, &error).await,
            Ended::Transient(error) => self.postpone(&pending.messages, &error).await,
        }
        self.instruments.unacked.sub(pending.messages.len() as i64);
        *pending = Pending::default();
        Ok(())
    }

    async fn postpone(&self, messages: &[Held], cause: &anyhow::Error) {
        let reason = retry_reason(cause);
        for message in messages {
            let (stream, stream_seq, delivered) = message.position();
            let verdict = Verdict::Retry(nak_delay(delivered));
            if let Err(error) = message.settle(self.replies, verdict).await {
                tracing::warn!(stream, stream_seq, error = %error, "JetStream archive nak failed");
            }
            self.instruments.retry(reason);
        }
    }

    async fn terminate(&self, messages: &[Held], cause: &anyhow::Error) {
        for message in messages {
            let (stream, stream_seq, num_delivered) = message.position();
            let verdict = Verdict::Terminate(PERMANENT_REASON);
            if let Err(error) = message.settle(self.replies, verdict).await {
                tracing::warn!(
                    stream,
                    stream_seq,
                    error = %error,
                    "JetStream archive terminate failed"
                );
            }
            self.instruments.file("dead_letter");
            tracing::error!(
                stream,
                stream_seq,
                num_delivered,
                batch_id = message.delivery.header("Nats-Msg-Id"),
                error = format!("{cause:#}"),
                "JetStream archive message dead-lettered after a permanent flush error"
            );
        }
    }

    fn hold(&self, pending: &mut Pending, delivery: Delivery) {
        if let Some(position) = &delivery.position {
            if let Some(&held) = pending.positions.get(&position.sequence) {
                pending.messages[held] = delivery.into();
                return;
            }
            pending
                .positions
                .insert(position.sequence, pending.messages.len());
        }
        pending
            .deadline
            .get_or_insert_with(|| Instant::now() + self.limits.interval);
        pending.size += delivery.payload.len();
        pending.messages.push(delivery.into());
        self.instruments.unacked.inc();
    }

    async fn collect(
        &self,
        source: &mut dyn Source,
        pending: &mut Pending,
        drain: &CancellationToken,
    ) -> Result<()> {
        while !self.stop.is_cancelled() {
            let now = Instant::now();
            let left = pending
                .deadline
                .map(|deadline| deadline.saturating_duration_since(now));
            if left == Some(Duration::ZERO) {
                self.write(pending, drain).await?;
                continue;
            }
            source
                .pull(left.map_or(FETCH_WAIT, |left| left.min(FETCH_WAIT)))
                .await?;
            let mut idle = true;
            while let Some(delivery) = source.next().await {
                idle = false;
                self.hold(pending, delivery?);
                if pending.size >= self.limits.flush_bytes
                    || pending.deadline.is_some_and(|at| Instant::now() >= at)
                {
                    self.write(pending, drain).await?;
                }
            }
            if idle {
                let until = Instant::now() + IDLE_WAIT;
                let until = pending.deadline.map_or(until, |at| at.min(until));
                tokio::select! {
                    () = sleep_until(until) => {}
                    () = self.stop.cancelled() => {}
                }
            }
        }
        Ok(())
    }

    pub async fn run(&self, source: &mut dyn Source) -> Result<()> {
        let drain = CancellationToken::new();
        let mut pending = Pending::default();
        let work = async {
            let collected = self.collect(source, &mut pending, &drain).await;
            let written = self.write(&mut pending, &drain).await;
            match (collected, written) {
                (Err(error), Err(also)) => Err(error.context(format!("{also:#}"))),
                (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
                (Ok(()), Ok(())) => Ok(()),
            }
        };
        let expire = async {
            self.stop.cancelled().await;
            sleep(self.limits.drain).await;
            drain.cancel();
            std::future::pending::<()>().await;
        };
        let result = tokio::select! {
            result = work => result,
            () = expire => Ok(()),
        };
        self.instruments.unacked.sub(pending.messages.len() as i64);
        result
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use chrono::DateTime;
    use jammy_s3::S3Error;

    use super::*;
    use crate::testing::{Recorded, delivery, instruments};

    struct Script {
        messages: VecDeque<Delivery>,
        pulls: usize,
        stop_after: usize,
        stop: CancellationToken,
    }

    #[async_trait]
    impl Source for Script {
        async fn pull(&mut self, wait: Duration) -> Result<()> {
            self.pulls += 1;
            if self.pulls > self.stop_after {
                self.stop.cancel();
            } else if self.messages.is_empty() {
                sleep(wait).await;
            }
            Ok(())
        }

        async fn next(&mut self) -> Option<Result<Delivery>> {
            self.messages.pop_front().map(Ok)
        }
    }

    type Outcome = Box<dyn Fn(usize) -> Result<()> + Send + Sync>;

    struct Flushes {
        sizes: Mutex<Vec<usize>>,
        outcome: Outcome,
    }

    #[async_trait]
    impl Flusher for Flushes {
        async fn flush(&self, messages: &[Held]) -> Result<()> {
            let mut sizes = self.sizes.lock().unwrap();
            sizes.push(messages.len());
            (self.outcome)(sizes.len())
        }
    }

    struct Ran {
        sizes: Vec<usize>,
        verdicts: Vec<(u64, Verdict)>,
        elapsed: Duration,
        result: Result<()>,
        retries: u64,
        dead: u64,
    }

    async fn run(
        sequences: &[u64],
        stop_after: usize,
        flush_bytes: usize,
        drain: Duration,
        outcome: impl Fn(usize) -> Result<()> + Send + Sync + 'static,
    ) -> Ran {
        let at = DateTime::UNIX_EPOCH;
        let stop = CancellationToken::new();
        let mut source = Script {
            messages: sequences
                .iter()
                .map(|sequence| delivery("raw-test", "a1", *sequence, at, &[at]))
                .collect(),
            pulls: 0,
            stop_after,
            stop: stop.clone(),
        };
        let flushes = Flushes {
            sizes: Mutex::default(),
            outcome: Box::new(outcome),
        };
        let (replies, instruments) = (Recorded::default(), instruments());
        let worker = Worker {
            flusher: &flushes,
            replies: &replies,
            limits: Limits {
                flush_bytes,
                interval: Duration::from_secs(10),
                ack_wait: Duration::from_secs(90),
                drain,
            },
            instruments: &instruments,
            stop: &stop,
        };
        let started = Instant::now();
        let result = worker.run(&mut source).await;
        assert_eq!(instruments.unacked.get(), 0);
        Ran {
            sizes: flushes.sizes.into_inner().unwrap(),
            verdicts: replies.verdicts(),
            elapsed: started.elapsed(),
            result,
            retries: instruments
                .files
                .with_label_values(&["retry", "server"])
                .get(),
            dead: instruments
                .files
                .with_label_values(&["dead_letter", ""])
                .get(),
        }
    }

    fn s3(status: u16) -> anyhow::Error {
        S3Error {
            status: Some(status),
            code: None,
            io: false,
            detail: "failed".into(),
        }
        .into()
    }

    #[tokio::test(start_paused = true)]
    async fn flushes_at_bytes_or_interval() {
        let by_size = run(&[1, 2, 3], 1, 1, Duration::ZERO, |_| Ok(())).await;
        assert_eq!(by_size.sizes, [1, 1, 1]);
        let by_time = run(&[1, 2, 2], 15, 1 << 20, Duration::ZERO, |_| Ok(())).await;
        assert_eq!(by_time.sizes, [2]);
        by_time.result.unwrap();
        assert!(by_time.elapsed >= Duration::from_secs(10));
    }

    #[tokio::test(start_paused = true)]
    async fn transient_failure_is_postponed_after_three_attempts() {
        let ran = run(&[7], 1, 1, Duration::ZERO, |_| Err(s3(503))).await;
        assert_eq!(ran.sizes, [1, 1, 1]);
        assert!(ran.elapsed >= Duration::from_secs(3));
        let [(7, Verdict::Retry(delay))] = ran.verdicts[..] else {
            panic!("{:?}", ran.verdicts);
        };
        assert!((4..=6).contains(&delay.as_secs()));
        assert_eq!((ran.retries, ran.dead), (1, 0));
        ran.result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_failure_is_terminated_at_once() {
        let ran = run(&[7], 1, 1, Duration::ZERO, |_| Err(s3(400))).await;
        assert_eq!(ran.sizes, [1]);
        assert_eq!(ran.verdicts, [(7, Verdict::Terminate(PERMANENT_REASON))]);
        assert_eq!((ran.retries, ran.dead), (0, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_retries_within_the_drain_budget() {
        let recovers = run(&[1], 1, 1 << 20, Duration::from_secs(5), |call| {
            if call < 3 { Err(s3(503)) } else { Ok(()) }
        })
        .await;
        assert_eq!(recovers.sizes.len(), 3);
        recovers.result.unwrap();
        let down = run(&[1], 1, 1 << 20, Duration::from_secs(5), |_| Err(s3(400))).await;
        down.result.unwrap_err();
        assert!(down.verdicts.is_empty());
        assert!(down.elapsed <= Duration::from_secs(6));
    }

    #[test]
    fn nak_delay_grows_to_a_minute() {
        for (delivered, base) in [
            (0, 5.0),
            (1, 5.0),
            (2, 10.0),
            (4, 40.0),
            (5, 60.0),
            (99, 60.0),
        ] {
            let delay = nak_delay(delivered).as_secs_f64();
            assert!(
                (base * 0.79..=base * 1.21).contains(&delay),
                "{delivered}: {delay}"
            );
        }
    }
}

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use jammy_common::hmacauth::Auth;
use jammy_common::instruction::{self, format_kw};
use jammy_common::obs::Metrics;
use prometheus::IntCounterVec;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::cycle::ERROR_BACKOFF;
use crate::dispatch::Dispatcher;
use crate::leader::{Leader, Parameters};

const VALID_UNTIL: &str = "valid_until";
const QUEUED_MAX_AGE: i64 = 900;
const READY_TIMEOUT: Duration = Duration::from_secs(1);
const RELEASE_BATCH: usize = 10;
const RESULTS: [&str; 6] = [
    "inserted",
    "duplicate",
    "expired",
    "conflict",
    "invalid",
    "error",
];

#[derive(Clone, Default)]
pub struct Message {
    pub id: String,
    pub receipt: String,
    pub body: String,
    pub attributes: HashMap<String, String>,
}

#[async_trait]
pub trait Queue: Send + Sync {
    async fn receive(&self, attributes: &[&str]) -> Result<Vec<Message>>;
    async fn delete(&self, receipt: &str) -> Result<()>;
    async fn release(&self, receipts: &[&str]) -> Result<()>;
    async fn check(&self) -> Result<()>;
}

pub struct Drain {
    queue: Box<dyn Queue>,
    leader: Arc<Leader>,
    dispatcher: Arc<Dispatcher>,
    auth: Auth,
    events: bool,
    results: IntCounterVec,
}

fn instruction_id(body: &str) -> String {
    let body: Option<HashMap<String, Value>> = serde_json::from_str(body).ok();
    match body.and_then(|mut fields| fields.remove("instruction_id")) {
        Some(Value::String(id)) => id,
        Some(other) => other.to_string(),
        None => "(unreadable body)".into(),
    }
}

fn router_expired(message: &Message) -> bool {
    let value = message.attributes.get(VALID_UNTIL);
    let valid_until = value.and_then(|text| text.trim().parse::<f64>().ok());
    valid_until.is_some_and(|until| until < Utc::now().timestamp_micros() as f64 / 1e6)
}

impl Drain {
    pub fn new(
        queue: Box<dyn Queue>,
        leader: Arc<Leader>,
        dispatcher: Arc<Dispatcher>,
        auth: Auth,
        events: bool,
        metrics: &Metrics,
    ) -> Result<Self> {
        let results = metrics.counter(
            "jammy_dispatcher_sqs_total",
            "SQS messages handled by result.",
            &["result"],
        )?;
        for result in RESULTS {
            results.with_label_values(&[result]);
        }
        Ok(Self {
            queue,
            leader,
            dispatcher,
            auth,
            events,
            results,
        })
    }

    pub async fn ready(&self) -> bool {
        let check = tokio::time::timeout(READY_TIMEOUT, self.queue.check());
        matches!(check.await, Ok(Ok(())))
    }

    pub async fn run(&self, interval: Duration) {
        loop {
            if !self.dispatcher.lease_state().active {
                tokio::time::sleep(interval).await;
            } else if !self.drain_once().await {
                tokio::time::sleep(ERROR_BACKOFF).await;
            }
        }
    }

    pub async fn drain_once(&self) -> bool {
        let active = || self.dispatcher.lease_state().active;
        if !active() {
            return true;
        }
        let headers = self.auth.headers();
        let names = [
            VALID_UNTIL,
            &headers.key_id,
            &headers.timestamp,
            &headers.signature,
        ];
        let messages = match self.queue.receive(&names).await {
            Ok(messages) => messages,
            Err(error) => {
                self.failed(&error);
                return false;
            }
        };
        for (index, message) in messages.iter().enumerate() {
            if !active() {
                self.release(&messages[index..]).await;
                return true;
            }
            let handled = match self.handle(message).await {
                Ok(result) if matches!(result, "inserted" | "duplicate" | "expired") => {
                    if !active() {
                        self.release(&messages[index..]).await;
                        return true;
                    }
                    let deleted = self.queue.delete(&message.receipt).await;
                    deleted.map(|()| result)
                }
                other => other,
            };
            match handled {
                Ok(result) => self.results.with_label_values(&[result]).inc(),
                Err(error) => {
                    self.failed(&error);
                    self.release(&messages[index..]).await;
                    return false;
                }
            }
        }
        true
    }

    async fn handle(&self, message: &Message) -> Result<&'static str> {
        let body = &message.body;
        if router_expired(message) {
            let id = instruction_id(body);
            tracing::warn!(instruction_id = id, "Discarded expired SQS instruction");
            return Ok("expired");
        }
        if let Err(code) = self.verify(message) {
            tracing::warn!(
                message_id = message.id,
                reason = "invalid",
                auth_error = code,
                instruction_id = instruction_id(body),
                "SQS instruction rejected"
            );
            return Ok("invalid");
        }
        let result = self.insert(body.as_bytes()).await?;
        if matches!(result, "invalid" | "conflict") {
            tracing::warn!(
                message_id = message.id,
                reason = result,
                instruction_id = instruction_id(body),
                "SQS instruction rejected"
            );
        }
        Ok(result)
    }

    fn verify(&self, message: &Message) -> Result<(), &'static str> {
        let headers = self.auth.headers();
        let attribute = |name: &str| message.attributes.get(name).ok_or("missing_signature");
        let signed = self.auth.validate_queued(
            attribute(&headers.key_id)?,
            attribute(&headers.timestamp)?,
            attribute(&headers.signature)?,
            QUEUED_MAX_AGE,
        )?;
        if !signed.verify("POST", "/v1/instructions", message.body.as_bytes()) {
            return Err("bad_signature");
        }
        Ok(())
    }

    async fn insert(&self, body: &[u8]) -> Result<&'static str> {
        let Ok(parsed) = instruction::parse(body, &["instruction_id"]) else {
            return Ok("invalid");
        };
        let digest = hex::encode(Sha256::digest(body));
        let target = format_kw(parsed.target_milli);
        let generation = self.leader.generation();
        let site_id = &self.dispatcher.site_id;
        let parameters: Parameters<'_> = &[
            &parsed.id,
            &body,
            &digest,
            &target,
            &parsed.valid_from,
            &parsed.valid_until,
            site_id,
            &parsed.routing_keys,
            &self.events,
        ];
        let sql = include_str!("sql/receive.sql");
        let inserted = self.leader.query(generation, sql, parameters).await?;
        if !inserted.is_empty() {
            return Ok("inserted");
        }
        let sql = "SELECT body_sha256 FROM jammy.instructions WHERE instruction_id = $1";
        let rows = self.leader.query(generation, sql, &[&parsed.id]).await?;
        let stored: &str = rows.first().context("stored instruction is gone")?.get(0);
        if stored != digest {
            return Ok("conflict");
        }
        let sql = include_str!("sql/expire_duplicate.sql");
        let parameters: Parameters<'_> = &[&parsed.id, site_id, &self.events];
        self.leader.execute(generation, sql, parameters).await?;
        Ok("duplicate")
    }

    async fn release(&self, messages: &[Message]) {
        for batch in messages.chunks(RELEASE_BATCH) {
            let receipts: Vec<_> = batch
                .iter()
                .map(|message| message.receipt.as_str())
                .collect();
            if let Err(error) = self.queue.release(&receipts).await {
                let error = format!("{error:#}");
                tracing::warn!(error, "SQS visibility reset failed");
            }
        }
    }

    fn failed(&self, error: &anyhow::Error) {
        self.results.with_label_values(&["error"]).inc();
        tracing::warn!(error = format!("{error:#}"), "SQS drain failed");
    }
}

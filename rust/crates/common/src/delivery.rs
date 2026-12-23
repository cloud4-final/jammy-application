use std::time::Duration;

use anyhow::{Result, anyhow};
use async_nats::{Client, HeaderMap, Subject};
use async_trait::async_trait;
use bytes::Bytes;

use crate::obs::nats_header;

#[derive(Clone, Debug)]
pub struct Position {
    pub stream: String,
    pub sequence: u64,
    pub delivered: u64,
}

#[derive(Clone, Debug)]
pub struct Delivery {
    pub payload: Bytes,
    pub headers: HeaderMap,
    pub position: Option<Position>,
    pub reply: Option<Subject>,
}

impl Delivery {
    pub fn header(&self, name: &str) -> &str {
        nats_header(&self.headers, name).unwrap_or_default()
    }
}

impl From<async_nats::jetstream::Message> for Delivery {
    fn from(message: async_nats::jetstream::Message) -> Self {
        let position = message.info().ok().map(|info| Position {
            stream: info.stream.to_string(),
            sequence: info.stream_sequence,
            delivered: info.delivered.max(0) as u64,
        });
        let message = message.message;
        Self {
            payload: message.payload,
            headers: message.headers.unwrap_or_default(),
            position,
            reply: message.reply,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Verdict {
    Ack,
    Retry(Duration),
    Terminate(&'static str),
    Progress,
}

#[async_trait]
pub trait Replies: Send + Sync {
    async fn reply(&self, delivery: &Delivery, verdict: Verdict) -> Result<()>;
}

#[async_trait]
impl Replies for Client {
    async fn reply(&self, delivery: &Delivery, verdict: Verdict) -> Result<()> {
        let subject = delivery
            .reply
            .clone()
            .ok_or_else(|| anyhow!("message has no reply subject"))?;
        let body = match verdict {
            Verdict::Ack => "+ACK".to_owned(),
            Verdict::Retry(delay) => format!("-NAK {{\"delay\":{}}}", delay.as_nanos()),
            Verdict::Progress => "+WPI".to_owned(),
            Verdict::Terminate("") => "+TERM".to_owned(),
            Verdict::Terminate(reason) => format!("+TERM {reason}"),
        };
        Ok(self.publish(subject, body.into()).await?)
    }
}

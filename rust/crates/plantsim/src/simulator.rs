use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::Result;
use axum::Router;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use bytes::Bytes;
use chrono::{DateTime, FixedOffset};
use http::{StatusCode, header};
use jammy_common::httpserver::read_body;
use jammy_common::obs::{self, Metrics};
use prometheus::{HistogramVec, IntCounterVec};
use serde::Deserialize;
use tokio::time::{sleep, timeout};
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::forward::{FORWARDED, Leader};
use crate::state::{Epochs, Store};

pub const ROUTE: &str = "/v1/commands";
const BODY_LIMIT: usize = 64 << 10;
const BODY_TIMEOUT: Duration = Duration::from_secs(30);
const SAVE_TIMEOUT: Duration = Duration::from_secs(2);
const RESTORE_RETRY: Duration = Duration::from_secs(2);

#[derive(Default, Deserialize)]
#[serde(default)]
struct Command {
    command_id: Option<String>,
    instruction_id: Option<String>,
    asset_id: Option<String>,
    reduction_kw: Option<String>,
    generation: Option<i64>,
    epoch: Option<i64>,
    valid_until: Option<DateTime<FixedOffset>>,
}

struct Order {
    id: String,
    asset: String,
    epoch: i64,
}

type Outcome = (StatusCode, &'static str);

const ACKED: Outcome = (StatusCode::OK, "acked");
const STALE: Outcome = (StatusCode::CONFLICT, "stale_epoch");
const FAILED: Outcome = (StatusCode::SERVICE_UNAVAILABLE, "error");
const NOT_LEADER: Outcome = (StatusCode::SERVICE_UNAVAILABLE, "not_leader");
const INVALID: Outcome = (StatusCode::BAD_REQUEST, "invalid_body");

#[derive(Default)]
struct Memory {
    epochs: Epochs,
    wanted: Epochs,
    outcomes: HashMap<String, Outcome>,
}

pub struct Simulator {
    pub delay: Duration,
    pub fail_ratio: f64,
    pub store: Option<Box<dyn Store>>,
    pub leader: Option<Leader>,
    serving: AtomicBool,
    memory: Mutex<Memory>,
    saving: tokio::sync::Mutex<()>,
    commands: IntCounterVec,
    duration: HistogramVec,
}

fn parse(body: &[u8]) -> Option<Order> {
    let command: Command = serde_json::from_slice(body).ok()?;
    let filled = |text: Option<String>| text.filter(|text| !text.is_empty());
    filled(command.instruction_id)?;
    filled(command.reduction_kw)?;
    command.generation?;
    let zero = DateTime::parse_from_rfc3339("0001-01-01T00:00:00Z").ok()?;
    command.valid_until.filter(|until| *until != zero)?;
    Some(Order {
        id: filled(command.command_id)?,
        asset: filled(command.asset_id)?,
        epoch: command.epoch.filter(|epoch| *epoch >= 0)?,
    })
}

fn raise(epochs: &mut Epochs, asset: &str, epoch: i64) {
    let known = epochs.entry(asset.to_owned()).or_insert(epoch);
    *known = epoch.max(*known);
}

fn respond((code, status): Outcome) -> Response {
    let body = format!("{{\"status\":\"{status}\"}}\n");
    (code, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

impl Memory {
    fn settled(&mut self, order: &Order) -> Option<Outcome> {
        if let Some(outcome) = self.outcomes.get(&order.id) {
            return Some(*outcome);
        }
        let known = self.epochs.get(&order.asset).copied().unwrap_or(0);
        (order.epoch < known).then(|| self.record(order, STALE))
    }

    fn record(&mut self, order: &Order, outcome: Outcome) -> Outcome {
        self.outcomes.insert(order.id.clone(), outcome);
        outcome
    }

    fn ack(&mut self, order: &Order) -> Outcome {
        self.epochs.insert(order.asset.clone(), order.epoch);
        self.record(order, ACKED)
    }

    fn covers(&self, order: &Order) -> bool {
        order.epoch <= self.epochs.get(&order.asset).copied().unwrap_or(0)
    }
}

struct Serving<'a>(&'a AtomicBool);

impl Drop for Serving<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Simulator {
    pub fn new(delay: Duration, fail_ratio: f64, metrics: &Metrics) -> Result<Self> {
        let commands = metrics.counter(
            "jammy_plantsim_commands_total",
            "Command outcomes.",
            &["result"],
        )?;
        for (_, status) in [ACKED, STALE, FAILED] {
            commands.with_label_values(&[status]);
        }
        Ok(Self {
            delay,
            fail_ratio,
            store: None,
            leader: None,
            serving: AtomicBool::new(true),
            memory: Mutex::default(),
            saving: tokio::sync::Mutex::default(),
            commands,
            duration: metrics.http_duration()?,
        })
    }

    pub fn follow(&mut self, store: Box<dyn Store>, leader: Leader) {
        self.store = Some(store);
        self.leader = Some(leader);
        self.serving = AtomicBool::new(false);
    }

    fn memory(&self) -> MutexGuard<'_, Memory> {
        self.memory.lock().expect("simulator lock")
    }

    async fn restore(&self) -> Result<()> {
        if let Some(store) = &self.store {
            let restored = store.load().await?;
            let mut memory = self.memory();
            for (asset, epoch) in restored {
                raise(&mut memory.epochs, &asset, epoch);
            }
        }
        Ok(())
    }

    pub async fn lead(&self) {
        while let Err(error) = self.restore().await {
            let error = format!("{error:#}");
            tracing::warn!(error, "plantsim state restore failed");
            sleep(RESTORE_RETRY).await;
        }
        let _serving = Serving(&self.serving);
        self.serving.store(true, Ordering::Release);
        std::future::pending::<()>().await;
    }

    async fn persist(&self, store: &dyn Store, order: &Order) -> Outcome {
        let _saving = self.saving.lock().await;
        let next = {
            let mut memory = self.memory();
            if let Some(outcome) = memory.settled(order) {
                return outcome;
            }
            if memory.covers(order) {
                return memory.ack(order);
            }
            let mut next = memory.epochs.clone();
            for (asset, epoch) in std::mem::take(&mut memory.wanted) {
                raise(&mut next, &asset, epoch);
            }
            raise(&mut next, &order.asset, order.epoch);
            next
        };
        let saved = timeout(SAVE_TIMEOUT, store.save(&next)).await;
        let error = match saved {
            Ok(Ok(())) => {
                let mut memory = self.memory();
                for (asset, epoch) in &next {
                    raise(&mut memory.epochs, asset, *epoch);
                }
                return memory.settled(order).unwrap_or_else(|| memory.ack(order));
            }
            Ok(Err(error)) => format!("{error:#}"),
            Err(_) => "timed out".to_owned(),
        };
        tracing::warn!(error, "plantsim state save failed");
        FAILED
    }

    async fn decide(&self, order: &Order) -> Outcome {
        let store = {
            let mut memory = self.memory();
            if let Some(outcome) = memory.settled(order) {
                return outcome;
            }
            if self.fail_ratio > 0.0 && rand::random::<f64>() < self.fail_ratio {
                return memory.record(order, FAILED);
            }
            match &self.store {
                Some(store) if !memory.covers(order) => {
                    raise(&mut memory.wanted, &order.asset, order.epoch);
                    store
                }
                _ => return memory.ack(order),
            }
        };
        self.persist(store.as_ref(), order).await
    }

    async fn execute(&self, body: Option<Bytes>) -> Outcome {
        let Some(order) = body.and_then(|body| parse(&body)) else {
            return INVALID;
        };
        sleep(self.delay).await;
        let outcome = self.decide(&order).await;
        self.commands.with_label_values(&[outcome.1]).inc();
        outcome
    }

    pub fn router(self: Arc<Self>) -> Router {
        Router::new().route(ROUTE, post(command)).with_state(self)
    }
}

async fn command(State(simulator): State<Arc<Simulator>>, request: Request) -> Response {
    let started = Instant::now();
    let (parts, body) = request.into_parts();
    let body = read_body(body, BODY_LIMIT, BODY_TIMEOUT).await.ok();
    if !simulator.serving.load(Ordering::Acquire) {
        let leader = simulator.leader.as_ref();
        let target = leader.and_then(|leader| Some((leader, leader.address()?)));
        return match (target, body) {
            _ if parts.headers.contains_key(FORWARDED) => respond(NOT_LEADER),
            (None, _) => respond(NOT_LEADER),
            (_, None) => respond(INVALID),
            (Some((leader, address)), Some(body)) => {
                leader.send(&address, parts.headers, body).await
            }
        };
    }
    let span = tracing::info_span!(
        "command",
        otel.name = "POST /v1/commands",
        otel.kind = "server",
        otel.status_code = tracing::field::Empty,
        http.request.method = "POST",
        http.route = ROUTE,
        http.response.status_code = tracing::field::Empty,
    );
    let _ = span.set_parent(obs::extract_http(&parts.headers));
    let outcome = simulator.execute(body).instrument(span.clone()).await;
    let code = outcome.0;
    span.record("http.response.status_code", code.as_u16());
    if code.is_server_error() {
        span.record("otel.status_code", "ERROR");
    }
    simulator
        .duration
        .with_label_values(&["POST", ROUTE, code.as_str()])
        .observe(started.elapsed().as_secs_f64());
    respond(outcome)
}

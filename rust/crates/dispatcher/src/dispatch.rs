use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use deadpool_postgres::Transaction;
use futures::{StreamExt, stream};
use http::{Request, StatusCode, Uri, header};
use http_body_util::{BodyExt, Full};
use jammy_common::httpclient::HttpClient;
use jammy_common::instruction::format_kw;
use jammy_common::obs::inject_http;
use jammy_common::timefmt::isoformat;
use serde::Serialize;
use serde_json::value::RawValue;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing::field::Empty;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::allocate::{self, Shares};
use crate::fence::Fence;
use crate::leader::{Leader, NotLeader, Parameters};
use crate::lease::{Clock, Lease};
use crate::metrics::Instruments;
use crate::ranking::Ranking;

const SEND_CONCURRENCY: usize = 8;
const RECORD_TIMEOUT: Duration = Duration::from_secs(15);

pub struct Options {
    pub gateway_url: String,
    pub command_timeout: Duration,
    pub state_max_age: Duration,
    pub ranking: Option<Duration>,
    pub min_remaining: Duration,
    pub control_events: bool,
    pub site_id: String,
    pub clock: Clock,
}

pub struct Dispatcher {
    pub(crate) leader: Arc<Leader>,
    pub(crate) lease: Option<Arc<Lease>>,
    pub(crate) fence: Fence,
    pub(crate) clock: Clock,
    pub(crate) site_id: String,
    pub(crate) instruments: Instruments,
    client: HttpClient,
    url: Uri,
    command_timeout: Duration,
    state_max_age: Duration,
    min_remaining: Duration,
    events: bool,
    ranking: Option<Ranking>,
}

struct Instruction {
    id: String,
    body: Vec<u8>,
    target_milli: i64,
    valid_until: DateTime<Utc>,
}

struct Command {
    id: String,
    asset_id: String,
    reduction_kw: String,
}

enum Claim {
    Nothing,
    Settled(String),
    Commands(Instruction, Vec<Command>),
}

#[derive(Serialize)]
struct CommandBody<'a> {
    command_id: &'a str,
    instruction_id: &'a str,
    asset_id: &'a str,
    reduction_kw: &'a str,
    generation: i64,
    epoch: i64,
    valid_until: String,
}

struct Outcome {
    result: &'static str,
    reason: String,
    status: u16,
}

fn routing_keys(body: &[u8]) -> Option<Option<Vec<String>>> {
    let fields: HashMap<String, Box<RawValue>> = serde_json::from_slice(body).ok()?;
    let Some(raw) = fields.get("routing_keys") else {
        return Some(None);
    };
    let keys: Option<Vec<Option<String>>> = serde_json::from_str(raw.get()).ok()?;
    Some(keys.map(|keys| {
        let keys = keys.into_iter().map(Option::unwrap_or_default);
        keys.filter(|key| !key.contains('\0')).collect()
    }))
}

impl Dispatcher {
    pub fn new(
        leader: Arc<Leader>,
        lease: Option<Arc<Lease>>,
        client: HttpClient,
        instruments: Instruments,
        options: Options,
    ) -> Result<Self> {
        let url = options.gateway_url.trim_end_matches('/');
        Ok(Self {
            leader,
            lease,
            fence: Fence::default(),
            clock: options.clock,
            instruments,
            client,
            url: format!("{url}/v1/commands").parse()?,
            command_timeout: options.command_timeout,
            state_max_age: options.state_max_age,
            min_remaining: options.min_remaining,
            events: options.control_events,
            ranking: options.ranking.map(|abnormal_lookback| Ranking {
                abnormal_lookback,
                state_max_age: options.state_max_age,
                events: options.control_events,
                site_id: options.site_id.clone(),
            }),
            site_id: options.site_id,
        })
    }

    pub async fn dispatch_next(
        &self,
        deadline: Instant,
        stop: &CancellationToken,
        seen: &[String],
    ) -> Result<Option<String>> {
        let state = self.lease_state();
        if !state.active {
            return Ok(None);
        }
        let owner = (self.leader.generation(), state.epoch);
        let started = Instant::now();
        let claim = timeout_at(deadline, self.claim(owner, seen)).await??;
        let (instruction, pending) = match claim {
            Claim::Nothing => return Ok(None),
            Claim::Settled(id) => return Ok(Some(id)),
            Claim::Commands(instruction, pending) => (instruction, pending),
        };
        let halted = AtomicBool::new(false);
        let sends = stream::iter(pending).map(async |command: Command| {
            if halted.load(Ordering::Relaxed) || stop.is_cancelled() {
                halted.store(true, Ordering::Relaxed);
                return Ok(());
            }
            let sent = self.send(deadline, &instruction, &command, owner).await;
            if !matches!(sent, Ok(true)) {
                halted.store(true, Ordering::Relaxed);
            }
            sent.map(drop)
        });
        let results: Vec<Result<()>> = sends.buffer_unordered(SEND_CONCURRENCY).collect().await;
        let mut outcome = results.into_iter().collect::<Result<()>>();
        let interrupted = halted.into_inner() || stop.is_cancelled() || Instant::now() >= deadline;
        if outcome.is_ok() && !interrupted {
            outcome = timeout_at(deadline, self.finalize(&instruction.id, owner)).await?;
        }
        self.instruments
            .duration
            .with_label_values(&[] as &[&str])
            .observe(started.elapsed().as_secs_f64());
        outcome.map(|()| Some(instruction.id))
    }

    async fn claim(&self, owner: (i64, i64), seen: &[String]) -> Result<Claim> {
        let mut client = self.leader.exclusive(owner.0).await?;
        let transaction = client.transaction().await?;
        if self.ranking.is_some() && !self.enter_fenced(&transaction, owner).await? {
            return Ok(Claim::Nothing);
        }
        let claim = self.claim_in(&transaction, owner, seen).await?;
        if self.ranking.is_some() && !self.fenced_by(&transaction, owner).await? {
            return Ok(Claim::Nothing);
        }
        transaction.commit().await?;
        Ok(claim)
    }

    async fn claim_in(
        &self,
        transaction: &Transaction<'_>,
        (generation, epoch): (i64, i64),
        seen: &[String],
    ) -> Result<Claim> {
        let statement = transaction
            .prepare_cached(include_str!("sql/claim.sql"))
            .await?;
        let Some(row) = transaction.query_opt(&statement, &[&seen]).await? else {
            return Ok(Claim::Nothing);
        };
        let instruction = Instruction {
            id: row.get(0),
            body: row.get(1),
            target_milli: row.get(2),
            valid_until: row.get(3),
        };
        let id = &instruction.id;
        if row.get::<_, &str>(4) == "accepted" {
            let (allocated, waiting) = self
                .allocate(transaction, &instruction, (generation, epoch))
                .await?;
            if !allocated && waiting {
                let remaining = instruction.valid_until - Utc::now();
                if remaining
                    .to_std()
                    .is_ok_and(|left| left > self.min_remaining)
                {
                    return Ok(Claim::Settled(instruction.id));
                }
                let statement = transaction
                    .prepare_cached(include_str!("sql/expire_waiting.sql"))
                    .await?;
                let parameters: Parameters<'_> =
                    &[id, &self.site_id, &generation, &epoch, &self.events];
                transaction.execute(&statement, parameters).await?;
                return Ok(Claim::Settled(instruction.id));
            }
            let mode = match self.ranking {
                Some(_) => "ranking",
                None => "proportional",
            };
            let statement = transaction
                .prepare_cached(include_str!("sql/allocated.sql"))
                .await?;
            let parameters: Parameters<'_> =
                &[&mode, id, &self.site_id, &generation, &epoch, &self.events];
            transaction.execute(&statement, parameters).await?;
        }
        let statement = transaction
            .prepare_cached(include_str!("sql/pending.sql"))
            .await?;
        let rows = transaction.query(&statement, &[id]).await?;
        let pending = rows.iter().map(|row| Command {
            id: row.get(0),
            asset_id: row.get(1),
            reduction_kw: row.get(2),
        });
        let pending = pending.collect();
        Ok(Claim::Commands(instruction, pending))
    }

    async fn allocate(
        &self,
        transaction: &Transaction<'_>,
        instruction: &Instruction,
        owner: (i64, i64),
    ) -> Result<(bool, bool)> {
        let Some(wanted) = routing_keys(&instruction.body) else {
            tracing::warn!("Instruction body is unreadable; allocating no commands");
            return Ok((false, false));
        };
        let (id, target) = (&instruction.id, instruction.target_milli);
        let (shares, waiting) = match &self.ranking {
            Some(ranking) => {
                ranking
                    .allocate(transaction, id, target, wanted.as_deref(), owner)
                    .await?
            }
            None => (self.proportional(transaction, target, wanted).await?, false),
        };
        let (assets, shares): (Vec<_>, Vec<_>) = shares
            .into_iter()
            .filter(|(_, share)| *share > 0)
            .map(|(asset, share)| (asset, format_kw(share)))
            .unzip();
        if assets.is_empty() {
            return Ok((false, waiting));
        }
        let statement = transaction
            .prepare_cached(include_str!("sql/insert_commands.sql"))
            .await?;
        let parameters: Parameters<'_> = &[id, &assets, &shares, &owner.0, &owner.1];
        transaction.execute(&statement, parameters).await?;
        Ok((true, waiting))
    }

    async fn proportional(
        &self,
        transaction: &Transaction<'_>,
        target: i64,
        wanted: Option<Vec<String>>,
    ) -> Result<Shares> {
        let statement = transaction
            .prepare_cached(include_str!("sql/capacity.sql"))
            .await?;
        let max_age = self.state_max_age.as_secs_f64();
        let rows = transaction.query(&statement, &[&max_age, &wanted]).await?;
        let capacity = rows.iter().map(|row| (row.get(0), row.get(1))).collect();
        Ok(allocate::proportional(target, &capacity))
    }

    fn may_send(&self, instruction: &Instruction, (generation, epoch): (i64, i64)) -> bool {
        let state = self.lease_state();
        state.active
            && state.epoch == epoch
            && self.leader.generation() == generation
            && instruction.valid_until > Utc::now()
    }

    async fn record(&self, generation: i64, sql: &str, parameters: Parameters<'_>) -> Result<bool> {
        let write = self.leader.execute(generation, sql, parameters);
        match timeout(RECORD_TIMEOUT, write).await? {
            Ok(_) => Ok(true),
            Err(error) if error.is::<NotLeader>() => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn send(
        &self,
        deadline: Instant,
        instruction: &Instruction,
        command: &Command,
        owner: (i64, i64),
    ) -> Result<bool> {
        let (generation, epoch) = owner;
        let allowed = || Instant::now() < deadline && self.may_send(instruction, owner);
        let mark = include_str!("sql/mark_sent.sql");
        if !allowed()
            || !self
                .record(generation, mark, &[&generation, &epoch, &command.id])
                .await?
            || !allowed()
        {
            return Ok(false);
        }
        let outcome = self
            .post(&CommandBody {
                command_id: &command.id,
                instruction_id: &instruction.id,
                asset_id: &command.asset_id,
                reduction_kw: &command.reduction_kw,
                generation,
                epoch,
                valid_until: isoformat(instruction.valid_until),
            })
            .await;
        let (result, reason) = (outcome.result, outcome.reason.as_str());
        if result != "acked" {
            tracing::warn!(
                instruction_id = instruction.id,
                command_id = command.id,
                asset_id = command.asset_id,
                result,
                reason,
                status_code = outcome.status,
                "Command send failed"
            );
        }
        let commands = &self.instruments.commands;
        commands.with_label_values(&[result, reason]).inc();
        let parameters: Parameters<'_> = &[
            &result,
            &command.id,
            &generation,
            &epoch,
            &self.site_id,
            &self.events,
        ];
        let record = include_str!("sql/record_result.sql");
        self.record(generation, record, parameters).await
    }

    async fn post(&self, command: &CommandBody<'_>) -> Outcome {
        let span = tracing::info_span!(
            "POST /v1/commands",
            otel.kind = "client",
            otel.status_code = Empty,
            http.request.method = "POST",
            url.full = %self.url,
            http.response.status_code = Empty,
        );
        let outcome = self.exchange(command).instrument(span.clone()).await;
        if outcome.status != 0 {
            span.record("http.response.status_code", outcome.status);
        }
        if outcome.status == 0 || outcome.status >= 500 {
            span.record("otel.status_code", "ERROR");
        }
        outcome
    }

    async fn exchange(&self, command: &CommandBody<'_>) -> Outcome {
        let transport = |result| Outcome {
            result,
            reason: "transport".into(),
            status: 0,
        };
        let body = Bytes::from(serde_json::to_vec(command).unwrap_or_default());
        let mut request = Request::new(Full::new(body));
        *request.method_mut() = http::Method::POST;
        *request.uri_mut() = self.url.clone();
        let media = header::HeaderValue::from_static("application/json");
        request.headers_mut().insert(header::CONTENT_TYPE, media);
        inject_http(&tracing::Span::current().context(), request.headers_mut());
        let deadline = Instant::now() + self.command_timeout;
        let response = match timeout_at(deadline, self.client.request(request)).await {
            Ok(Ok(response)) => response,
            Ok(Err(_)) => return transport("error"),
            Err(_) => return transport("timeout"),
        };
        let status = response.status();
        let mut body = response.into_body();
        let discard = async { while let Some(Ok(_)) = body.frame().await {} };
        let _ = timeout_at(deadline, discard).await;
        let (result, reason) = match status {
            StatusCode::OK => ("acked", String::new()),
            StatusCode::CONFLICT => ("stale_epoch", "4xx".into()),
            _ => ("error", format!("{}xx", status.as_u16() / 100)),
        };
        Outcome {
            result,
            reason,
            status: status.as_u16(),
        }
    }

    async fn finalize(&self, id: &str, (generation, epoch): (i64, i64)) -> Result<()> {
        let parameters: Parameters<'_> = &[&id, &self.site_id, &generation, &epoch, &self.events];
        let sql = include_str!("sql/finalize.sql");
        for row in self.leader.query(generation, sql, parameters).await? {
            let status: &str = row.get(0);
            tracing::info!(instruction_id = id, status, "Instruction finalized");
        }
        Ok(())
    }

    pub async fn backlog(&self) -> Result<(i64, f64)> {
        let sql = include_str!("sql/backlog.sql");
        let rows = self
            .leader
            .query(self.leader.generation(), sql, &[])
            .await?;
        let row = rows.first().context("backlog query returned no row")?;
        Ok((
            row.try_get(0)?,
            row.try_get::<_, Option<f64>>(1)?.unwrap_or(0.0),
        ))
    }

    pub async fn expire(&self) -> Result<()> {
        let (generation, epoch) = (self.leader.generation(), self.lease_state().epoch);
        let parameters: Parameters<'_> = &[&self.site_id, &generation, &epoch, &self.events];
        let sql = include_str!("sql/expire.sql");
        for row in self.leader.query(generation, sql, parameters).await? {
            let (id, previous): (&str, &str) = (row.get(0), row.get(1));
            tracing::info!(
                instruction_id = id,
                status = "expired",
                previous_status = previous,
                "Instruction expired"
            );
        }
        Ok(())
    }

    pub async fn refresh_ranking(&self) -> Result<()> {
        let state = self.lease_state();
        let Some(ranking) = self.ranking.as_ref().filter(|_| state.active) else {
            return Ok(());
        };
        let owner = (self.leader.generation(), state.epoch);
        let mut client = self.leader.exclusive(owner.0).await?;
        let transaction = client.transaction().await?;
        if !self.enter_fenced(&transaction, owner).await? {
            return Ok(());
        }
        ranking.refresh(&transaction, owner.0, owner.1).await?;
        if self.fenced_by(&transaction, owner).await? {
            transaction.commit().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_routing_keys() {
        let keys = |body: &str| routing_keys(body.as_bytes());
        assert_eq!(keys("{}"), Some(None));
        assert_eq!(keys(r#"{"routing_keys":null}"#), Some(None));
        assert_eq!(
            keys(r#"{"routing_keys":["a","b\u0000"]}"#),
            Some(Some(vec!["a".into()]))
        );
        assert_eq!(
            keys(r#"{"routing_keys":1,"routing_keys":["b"]}"#),
            Some(Some(vec!["b".into()]))
        );
        for unreadable in ["not json", "null", "[]", r#"{"routing_keys":"a"}"#] {
            assert_eq!(keys(unreadable), None, "{unreadable}");
        }
    }
}

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use anyhow::Result;
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use jammy_common::dbx::Checkout;
use serde::Serialize;
use serde_json::Value;
use tokio::try_join;
use tokio_postgres::Row;
use tokio_postgres::types::ToSql;

use crate::sql;
use crate::types::{Decimal, Details, Time};

const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error)]
#[error("invalid stored instruction")]
pub struct StoredInstruction;

macro_rules! record {
    ($name:ident { $($field:ident: $kind:ty),* $(,)? } $(+ { $($extra:ident: $extra_kind:ty = $default:expr),* $(,)? })?) => {
        #[derive(Serialize)]
        pub struct $name {
            $(pub $field: $kind,)*
            $($(pub $extra: $extra_kind,)*)?
        }

        impl TryFrom<&Row> for $name {
            type Error = tokio_postgres::Error;

            fn try_from(row: &Row) -> Result<Self, Self::Error> {
                Ok(Self {
                    $($field: row.try_get(stringify!($field))?,)*
                    $($($extra: $default,)*)?
                })
            }
        }
    };
}

record!(InstructionRow {
    allocation_mode: Option<String>,
    dispatched_kw: Decimal,
    instruction_id: String,
    observed_reduction_kw: Option<Decimal>,
    received_at: Time,
    status: String,
    target_reduction_kw: Decimal,
    valid_from: Time,
    valid_until: Time,
});

record!(InstructionCommand {
    acked_at: Option<Time>,
    asset_id: String,
    command_id: String,
    expected_kw: Option<Decimal>,
    observed_reduction_kw: Option<Decimal>,
    reduction_kw: Decimal,
    sent_at: Option<Time>,
    status: String,
    verdict: Option<String>,
});

record!(Exclusion {
    asset_id: String,
    reasons: Vec<String>,
});

record!(RankingRow {
    abnormal: Vec<String>,
    asset_id: String,
    capacity_kw: Decimal,
    cumulative_reduction_kw: Decimal,
    current_power_kw: Decimal,
    last_acked_at: Option<Time>,
    last_curtailed_round_at: Option<Time>,
    rank_order: Option<i32>,
    tenant_id: String,
    updated_at: Time,
});

record!(Anomaly {
    details: Details,
    kind: String,
    routing_key: String,
    window_end: Time,
    window_start: Time,
});

record!(PlantCommand {
    acked_at: Option<Time>,
    allocation_mode: Option<String>,
    asset_id: String,
    command_id: String,
    expected_kw: Option<Decimal>,
    instruction_id: String,
    instruction_status: String,
    observed_reduction_kw: Option<Decimal>,
    received_at: Time,
    reduction_kw: Decimal,
    sent_at: Option<Time>,
    status: String,
    target_reduction_kw: Decimal,
    valid_from: Time,
    valid_until: Time,
    verdict: Option<String>,
});

record!(SeriesPoint {
    minute: Time,
    power_kw: Option<Decimal>,
});

record!(TrendPoint {
    minute: Time,
    plant_count: i64,
    power_kw: Decimal,
});

record!(Measurement {
    baseline_at: Time,
    baseline_power_kw: Option<Decimal>,
    instruction_id: String,
    observed_at: Time,
    observed_power_kw: Option<Decimal>,
});

#[derive(Serialize)]
pub struct Overview {
    #[serde(skip)]
    pub basis_as_of: Option<DateTime<Utc>>,
    abnormal_count: i64,
    abnormal_counts: BTreeMap<String, i64>,
    instruction_counts: BTreeMap<String, i64>,
    normal_count: i64,
    plant_count: i64,
    total_power_kw: Decimal,
}

#[derive(Serialize)]
pub struct InstructionDetail {
    allocation_exclusions: Vec<Exclusion>,
    allocation_mode: Option<String>,
    commands: Vec<InstructionCommand>,
    dispatched_kw: Decimal,
    instruction_id: String,
    observed_reduction_kw: Option<Decimal>,
    received_at: Time,
    status: String,
    target_reduction_kw: Decimal,
    valid_from: Time,
    valid_until: Time,
}

#[derive(Serialize)]
pub struct AllocationReason {
    code: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    reasons: Vec<String>,
}

#[derive(Serialize)]
pub struct PlantDetail {
    asset_id: String,
    capacity_kw: Decimal,
    commands: Vec<PlantCommand>,
    current_power_kw: Decimal,
    measurement: Option<Measurement>,
    profile: String,
    ranking: Option<RankingRow>,
    reason: Option<AllocationReason>,
    series: Vec<SeriesPoint>,
    tenant_id: String,
}

type Parameters<'a, const N: usize> = [&'a (dyn ToSql + Sync); N];

async fn begin(pool: &Pool) -> Result<Checkout> {
    let client = Checkout::new(pool, ACQUIRE_TIMEOUT).await?;
    client
        .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    Ok(client)
}

async fn commit(client: Checkout) -> Result<()> {
    client.batch_execute("COMMIT").await?;
    client.keep();
    Ok(())
}

async fn rows<const N: usize>(
    client: &Checkout,
    sql: &str,
    parameters: Parameters<'_, N>,
) -> Result<Vec<Row>> {
    let statement = client.prepare_cached(sql).await?;
    Ok(client.query(&statement, &parameters).await?)
}

async fn fetch<T, const N: usize>(
    client: &Checkout,
    sql: &str,
    parameters: Parameters<'_, N>,
) -> Result<Vec<T>>
where
    T: for<'a> TryFrom<&'a Row, Error = tokio_postgres::Error>,
{
    let rows = rows(client, sql, parameters).await?;
    let records: Result<Vec<T>, _> = rows.iter().map(T::try_from).collect();
    Ok(records?)
}

async fn fetch_one<T, const N: usize>(
    client: &Checkout,
    sql: &str,
    parameters: Parameters<'_, N>,
) -> Result<Option<T>>
where
    T: for<'a> TryFrom<&'a Row, Error = tokio_postgres::Error>,
{
    Ok(fetch(client, sql, parameters).await?.into_iter().next())
}

fn counts(rows: &[Row], keys: &[&str]) -> Result<BTreeMap<String, i64>> {
    let mut counts: BTreeMap<_, _> = keys.iter().map(|key| ((*key).to_owned(), 0)).collect();
    for row in rows {
        counts.insert(row.try_get(0)?, row.try_get(1)?);
    }
    Ok(counts)
}

pub async fn overview(pool: &Pool, max_age: f64) -> Result<Overview> {
    let client = begin(pool).await?;
    let (totals, ranking, abnormal, instructions) = try_join!(
        rows(&client, sql::OVERVIEW, [&max_age]),
        rows(&client, sql::RANKING_COUNTS, []),
        rows(&client, sql::ABNORMAL_COUNTS, []),
        rows(&client, sql::INSTRUCTION_COUNTS, []),
    )?;
    commit(client).await?;
    Ok(Overview {
        basis_as_of: totals[0].try_get("basis_as_of")?,
        abnormal_count: ranking[0].try_get("abnormal_count")?,
        abnormal_counts: counts(
            &abnormal,
            &["no_telemetry", "over_capacity", "drop", "command_failed"],
        )?,
        instruction_counts: counts(
            &instructions,
            &[
                "accepted",
                "dispatching",
                "dispatched",
                "partially_dispatched",
                "expired",
            ],
        )?,
        normal_count: ranking[0].try_get("normal_count")?,
        plant_count: totals[0].try_get("plant_count")?,
        total_power_kw: totals[0].try_get("total_power_kw")?,
    })
}

pub async fn submit_basis(
    pool: &Pool,
    max_age: f64,
    keys: Option<&[String]>,
) -> Result<Option<DateTime<Utc>>> {
    let client = Checkout::new(pool, ACQUIRE_TIMEOUT).await?;
    let rows = rows(&client, sql::SUBMIT_BASIS, [&max_age, &keys]).await?;
    client.keep();
    Ok(rows[0].try_get(0)?)
}

async fn list<T, const N: usize>(
    pool: &Pool,
    sql: &str,
    parameters: Parameters<'_, N>,
) -> Result<Vec<T>>
where
    T: for<'a> TryFrom<&'a Row, Error = tokio_postgres::Error>,
{
    let client = begin(pool).await?;
    let records = fetch(&client, sql, parameters).await?;
    commit(client).await?;
    Ok(records)
}

pub async fn instructions(pool: &Pool, limit: i32) -> Result<Vec<InstructionRow>> {
    list(pool, sql::INSTRUCTIONS, [&i64::from(limit)]).await
}

pub async fn ranking(pool: &Pool, max_age: f64) -> Result<Vec<RankingRow>> {
    list(pool, sql::RANKING, [&max_age]).await
}

pub async fn anomalies(pool: &Pool, minutes: i32) -> Result<Vec<Anomaly>> {
    list(pool, sql::ANOMALIES, [&minutes]).await
}

pub async fn trend(pool: &Pool) -> Result<Vec<TrendPoint>> {
    list(pool, sql::TREND, []).await
}

pub async fn instruction_detail(pool: &Pool, id: &str) -> Result<Option<InstructionDetail>> {
    let client = begin(pool).await?;
    let (row, commands, allocation_exclusions) = try_join!(
        fetch_one::<InstructionRow, _>(&client, sql::INSTRUCTION, [&id]),
        fetch(&client, sql::INSTRUCTION_COMMANDS, [&id]),
        fetch(&client, sql::EXCLUSIONS, [&id]),
    )?;
    commit(client).await?;
    Ok(row.map(|row| InstructionDetail {
        allocation_exclusions,
        allocation_mode: row.allocation_mode,
        commands,
        dispatched_kw: row.dispatched_kw,
        instruction_id: row.instruction_id,
        observed_reduction_kw: row.observed_reduction_kw,
        received_at: row.received_at,
        status: row.status,
        target_reduction_kw: row.target_reduction_kw,
        valid_from: row.valid_from,
        valid_until: row.valid_until,
    }))
}

async fn plant(client: &Checkout, asset_id: &str, max_age: f64) -> Result<Option<PlantDetail>> {
    let (row, ranking, commands) = try_join!(
        rows(client, sql::PLANT, [&max_age, &asset_id]),
        fetch_one(client, sql::PLANT_RANKING, [&max_age, &asset_id]),
        fetch(client, sql::PLANT_COMMANDS, [&asset_id]),
    )?;
    let Some(row) = row.first() else {
        return Ok(None);
    };
    Ok(Some(PlantDetail {
        asset_id: row.try_get("asset_id")?,
        capacity_kw: row.try_get("capacity_kw")?,
        commands,
        current_power_kw: row.try_get("current_power_kw")?,
        measurement: None,
        profile: row.try_get("profile")?,
        ranking,
        reason: None,
        series: Vec::new(),
        tenant_id: row.try_get("tenant_id")?,
    }))
}

pub async fn recent_plant(
    pool: &Pool,
    asset_id: &str,
    max_age: f64,
) -> Result<Option<PlantDetail>> {
    let client = begin(pool).await?;
    let (plant, series) = try_join!(
        plant(&client, asset_id, max_age),
        fetch(&client, sql::RECENT_SERIES, [&asset_id]),
    )?;
    commit(client).await?;
    Ok(plant.map(|plant| PlantDetail { series, ..plant }))
}

pub async fn plant_for_instruction(
    pool: &Pool,
    asset_id: &str,
    instruction_id: &str,
    max_age: f64,
    grace: f64,
) -> Result<Option<PlantDetail>> {
    let client = begin(pool).await?;
    let (plant, selected) = try_join!(
        plant(&client, asset_id, max_age),
        rows(
            &client,
            sql::SELECTED_INSTRUCTION,
            [&grace, &asset_id, &instruction_id]
        ),
    )?;
    let (Some(plant), Some(selected)) = (plant, selected.first()) else {
        commit(client).await?;
        return Ok(None);
    };
    let reason = Some(allocation_reason(selected, asset_id)?);
    let start = selected.try_get::<_, Time>("start_minute")?.0;
    let observed = selected.try_get::<_, Time>("observed_at")?.0;
    let until = selected.try_get::<_, Time>("valid_until")?.0;
    let (measurement, series) = try_join!(
        fetch_one(
            &client,
            sql::MEASUREMENT,
            [&start, &observed, &instruction_id, &asset_id, &until]
        ),
        fetch(&client, sql::SELECTED_SERIES, [&asset_id, &start, &until]),
    )?;
    commit(client).await?;
    Ok(Some(PlantDetail {
        measurement,
        reason,
        series,
        ..plant
    }))
}

fn routing_keys(body: &[u8]) -> Result<Option<Vec<String>>, StoredInstruction> {
    let mut body: HashMap<String, Value> =
        serde_json::from_slice(body).map_err(|_| StoredInstruction)?;
    let keys = body.remove("routing_keys").unwrap_or_default();
    serde_json::from_value(keys).map_err(|_| StoredInstruction)
}

fn allocation_reason(selected: &Row, asset_id: &str) -> Result<AllocationReason> {
    let keys = routing_keys(selected.try_get("body")?)?;
    let reasons: Option<Vec<String>> = selected.try_get("reasons")?;
    let status: &str = selected.try_get("status")?;
    let mode: Option<&str> = selected.try_get("allocation_mode")?;
    let command: Option<&str> = selected.try_get("command_status")?;
    let verdict: Option<&str> = selected.try_get("verdict")?;
    let reasons = reasons.unwrap_or_default();
    let code = if keys.is_some_and(|keys| keys.iter().all(|key| key != asset_id)) {
        "not_targeted"
    } else if !reasons.is_empty() {
        let code = "excluded".to_owned();
        return Ok(AllocationReason { code, reasons });
    } else if status == "accepted" {
        "awaiting_allocation"
    } else {
        match (command, verdict) {
            (None, _) if mode == Some("ranking") => "not_reached",
            (None, _) => "no_allocation",
            (Some("acked"), None | Some("")) => "awaiting_compliance",
            (Some("acked"), Some(verdict)) => verdict,
            (Some(command), _) => command,
        }
    };
    Ok(AllocationReason {
        code: code.to_owned(),
        reasons: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_routing_keys() {
        assert_eq!(routing_keys(b"{}").unwrap(), None);
        assert_eq!(routing_keys(br#"{"routing_keys":null}"#).unwrap(), None);
        let keys = routing_keys(br#"{"routing_keys":["a","b"]}"#).unwrap();
        assert_eq!(keys, Some(vec!["a".to_owned(), "b".to_owned()]));
        for bad in [&b"null"[..], b"[]", b"x", br#"{"routing_keys":"a"}"#] {
            assert!(routing_keys(bad).is_err());
        }
    }
}

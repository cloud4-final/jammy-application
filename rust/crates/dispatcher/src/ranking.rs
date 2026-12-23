use std::collections::HashSet;
use std::time::Duration;

use anyhow::Result;
use deadpool_postgres::Transaction;
use serde::Serialize;

use crate::allocate::{self, Shares};

const MAX_FUTURE_SECONDS: f64 = 300.0;
const ACTIVE_CURTAILMENT: &str = "active_curtailment";

pub struct Ranking {
    pub abnormal_lookback: Duration,
    pub state_max_age: Duration,
    pub events: bool,
    pub site_id: String,
}

struct Ranked {
    asset_id: String,
    abnormal: Vec<String>,
    power: f64,
}

#[derive(Serialize)]
struct Exclusion {
    asset_id: String,
    reasons: Vec<String>,
}

impl Ranking {
    async fn rank(
        &self,
        transaction: &Transaction<'_>,
        generation: i64,
        epoch: i64,
    ) -> Result<Vec<Ranked>> {
        let statement = transaction
            .prepare_cached(include_str!("sql/rank.sql"))
            .await?;
        let rows = transaction
            .query(
                &statement,
                &[
                    &self.state_max_age.as_secs_f64(),
                    &self.abnormal_lookback.as_secs_f64(),
                    &MAX_FUTURE_SECONDS,
                    &self.site_id,
                    &generation,
                    &epoch,
                    &self.events,
                ],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|row| Ranked {
                asset_id: row.get("asset_id"),
                abnormal: row.get("abnormal"),
                power: row.get("power"),
            })
            .collect())
    }

    pub async fn refresh(
        &self,
        transaction: &Transaction<'_>,
        generation: i64,
        epoch: i64,
    ) -> Result<()> {
        self.rank(transaction, generation, epoch).await.map(drop)
    }

    pub async fn allocate(
        &self,
        transaction: &Transaction<'_>,
        instruction_id: &str,
        target_milli: i64,
        wanted: Option<&[String]>,
        (generation, epoch): (i64, i64),
    ) -> Result<(Shares, bool)> {
        let assets = self.rank(transaction, generation, epoch).await?;
        let statement = transaction
            .prepare_cached(include_str!("sql/active_assets.sql"))
            .await?;
        let rows = transaction.query(&statement, &[&instruction_id]).await?;
        let active: HashSet<&str> = rows.iter().map(|row| row.get(0)).collect();
        let wanted: Option<HashSet<_>> = wanted.map(|assets| assets.iter().collect());
        let mut has_active = false;
        let mut available = Vec::new();
        let mut excluded = Vec::new();
        for asset in assets {
            if wanted
                .as_ref()
                .is_some_and(|wanted| !wanted.contains(&asset.asset_id))
            {
                continue;
            }
            let mut reasons = asset.abnormal;
            if active.contains(asset.asset_id.as_str()) {
                reasons.push(ACTIVE_CURTAILMENT.to_owned());
                has_active = true;
            }
            if reasons.is_empty() {
                available.push((asset.asset_id, asset.power));
            } else {
                excluded.push(Exclusion {
                    asset_id: asset.asset_id,
                    reasons,
                });
            }
        }
        let clear = "DELETE FROM jammy.allocation_exclusions WHERE instruction_id = $1";
        transaction.execute(clear, &[&instruction_id]).await?;
        if !excluded.is_empty() {
            let statement = transaction
                .prepare_cached(include_str!("sql/insert_exclusions.sql"))
                .await?;
            let excluded = serde_json::to_value(excluded)?;
            transaction
                .execute(&statement, &[&instruction_id, &excluded])
                .await?;
        }
        let available = available.iter();
        let available = available.map(|(asset, power)| (asset.as_str(), *power));
        Ok((allocate::ranked(target_milli, available), has_active))
    }
}

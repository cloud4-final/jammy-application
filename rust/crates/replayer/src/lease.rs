use std::collections::HashMap;
use std::sync::OnceLock;

use anyhow::{Context, Result, anyhow, bail, ensure};
use async_trait::async_trait;
use aws_config::SdkConfig;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::types::AttributeValue;
use chrono::Utc;

pub type Item = HashMap<String, AttributeValue>;

#[derive(Debug)]
pub struct LeaseLost;

impl std::fmt::Display for LeaseLost {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("lease check failed")
    }
}

#[async_trait]
pub trait Table: Send + Sync {
    async fn read(&self) -> Result<Option<Item>>;
}

pub struct Dynamo {
    client: Client,
    table: String,
    key: (String, String),
}

impl Dynamo {
    pub fn new(sdk: &SdkConfig, endpoint: &str, table: &str, key: (&str, &str)) -> Self {
        let mut config = aws_sdk_dynamodb::config::Builder::from(sdk);
        if !endpoint.is_empty() {
            config = config.endpoint_url(endpoint);
        }
        Self {
            client: Client::from_conf(config.build()),
            table: table.to_owned(),
            key: (key.0.to_owned(), key.1.to_owned()),
        }
    }
}

#[async_trait]
impl Table for Dynamo {
    async fn read(&self) -> Result<Option<Item>> {
        let (name, value) = self.key.clone();
        let output = self
            .client
            .get_item()
            .table_name(&self.table)
            .key(name, AttributeValue::S(value))
            .consistent_read(true)
            .send()
            .await?;
        Ok(output.item)
    }
}

pub struct Guard {
    table: Box<dyn Table>,
    holder: String,
    epoch: OnceLock<i64>,
}

fn number(item: &Item, name: &str) -> Result<i64> {
    let value = item.get(name).and_then(|value| value.as_n().ok());
    value
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| anyhow!("invalid {name}"))
}

impl Guard {
    pub fn new(table: Box<dyn Table>, holder: &str, epoch: Option<i64>) -> Self {
        Self {
            table,
            holder: holder.to_owned(),
            epoch: epoch.map(OnceLock::from).unwrap_or_default(),
        }
    }

    async fn inspect(&self) -> Result<()> {
        let Some(item) = self.table.read().await? else {
            bail!("no lease item");
        };
        let holder = item.get("holder").and_then(|value| value.as_s().ok());
        ensure!(
            holder == Some(&self.holder),
            "holder is not {}",
            self.holder
        );
        let epoch = number(&item, "epoch")?;
        ensure!(epoch >= 1, "invalid epoch");
        ensure!(
            number(&item, "expires_at")? > Utc::now().timestamp(),
            "lease expired"
        );
        let known = *self.epoch.get_or_init(|| epoch);
        ensure!(epoch == known, "epoch changed from {known} to {epoch}");
        Ok(())
    }

    pub async fn check(&self) -> Result<()> {
        self.inspect().await.context(LeaseLost)
    }
}

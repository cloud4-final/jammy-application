use std::collections::BTreeMap;

use anyhow::{Context, Result};
use async_trait::async_trait;
use jammy_common::kube::Object;
use serde_json::json;

const KEY: &str = "max_epoch.json";

pub type Epochs = BTreeMap<String, i64>;

#[async_trait]
pub trait Store: Send + Sync {
    async fn load(&self) -> Result<Epochs>;
    async fn save(&self, epochs: &Epochs) -> Result<()>;
}

#[async_trait]
impl Store for Object {
    async fn load(&self) -> Result<Epochs> {
        let document = self.get().await?.unwrap_or_default();
        match document["data"][KEY].as_str() {
            Some(text) if !text.is_empty() => serde_json::from_str(text).context(KEY),
            _ => Ok(Epochs::new()),
        }
    }

    async fn save(&self, epochs: &Epochs) -> Result<()> {
        let text = serde_json::to_string(epochs)?;
        match self.get().await? {
            Some(mut document) => {
                document["data"][KEY] = json!(text);
                self.update(document).await?;
            }
            None => {
                self.create("data", json!({KEY: text})).await?;
            }
        }
        Ok(())
    }
}

use std::time::Duration;

use anyhow::{Context, Result, bail};
use aws_sdk_secretsmanager::Client;

const SCHEME: &str = "secretsmanager://";
const TIMEOUT: Duration = Duration::from_secs(5);

async fn secret(name: &str) -> Result<Vec<u8>> {
    let sdk = jammy_s3::ambient("ap-northeast-2").await?;
    let secret = Client::new(&sdk).get_secret_value().secret_id(name);
    let value = secret.send().await?.secret_string;
    let value = value.context("expected a Secrets Manager SecretString")?;
    Ok(value.into_bytes())
}

pub async fn read(path: &str) -> Result<Vec<u8>> {
    let Some(name) = path.strip_prefix(SCHEME) else {
        return Ok(tokio::fs::read(path).await?);
    };
    if name.is_empty() {
        bail!("missing Secrets Manager secret name");
    }
    tokio::time::timeout(TIMEOUT, secret(name))
        .await
        .context("Secrets Manager read timed out")?
}

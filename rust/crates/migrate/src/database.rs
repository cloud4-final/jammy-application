use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use deadpool_postgres::Object;
use jammy_common::{config::lookup, dbx};
use percent_encoding::percent_decode_str;
use tokio::time::timeout;
use tokio_postgres::error::ErrorPosition;

use crate::plan::Step;

const LOCK_TIMEOUT: Duration = Duration::from_secs(15);
const LOCK_SALT: u32 = 1_486_364_155;

pub struct Database {
    client: Object,
    lock: i64,
}

pub fn url(flag: Option<String>) -> Result<String> {
    let raw = match flag {
        Some(url) => url,
        None => lookup("DATABASE_URL", "")?,
    };
    if raw.is_empty() {
        bail!("DATABASE_URL is required");
    }
    let url = raw.split('#').next().unwrap_or_default();
    let mut url = match url.strip_prefix("pgx5://") {
        Some(rest) => format!("postgres://{rest}"),
        None => url.to_owned(),
    };
    for (parameter, variable) in [
        ("connect_timeout", "PGCONNECT_TIMEOUT"),
        ("options", "PGOPTIONS"),
    ] {
        let value = std::env::var(variable).unwrap_or_default();
        let query = url.split_once('?').map(|(_, query)| query);
        let mut names = query.into_iter().flat_map(|query| query.split('&'));
        let given = names.any(|pair| pair.split('=').next() == Some(parameter));
        if !value.is_empty() && !given {
            let separator = if query.is_some() { '&' } else { '?' };
            let value =
                percent_encoding::utf8_percent_encode(&value, percent_encoding::NON_ALPHANUMERIC);
            url = format!("{url}{separator}{parameter}={value}");
        }
    }
    Ok(url)
}

fn lock_id(url: &str) -> i64 {
    let location = url.split('?').next().unwrap_or_default();
    let location = location.split_once("://").map_or("", |(_, rest)| rest);
    let path = location.find('/').map_or("", |start| &location[start..]);
    let path = percent_decode_str(path).decode_utf8_lossy();
    let name = format!("public\0schema_migrations\0{path}");
    i64::from(crc32fast::hash(name.as_bytes()).wrapping_mul(LOCK_SALT))
}

fn located(error: &tokio_postgres::Error, sql: &str, file: &Path) -> anyhow::Error {
    let file = file.file_name().unwrap_or_default().to_string_lossy();
    let Some(cause) = error.as_db_error() else {
        return anyhow!("{file}: {error}");
    };
    let line = match cause.position() {
        Some(ErrorPosition::Original(position)) => {
            let before = sql.chars().take(*position as usize);
            format!(" line {}", before.filter(|c| *c == '\n').count() + 1)
        }
        _ => String::new(),
    };
    let detail = cause.detail().map(|detail| format!(", {detail}"));
    let detail = detail.unwrap_or_default();
    anyhow!(
        "migration failed: {}{detail} in {file}{line}",
        cause.message()
    )
}

impl Database {
    pub async fn open(url: &str) -> Result<Self> {
        let client = dbx::Settings::parse(url, 1)?.open()?.get().await?;
        let database = Self {
            client,
            lock: lock_id(url),
        };
        database.lock().await?;
        let ready = database.ensure_table().await;
        ready.context("prepare public.schema_migrations")?;
        Ok(database)
    }

    async fn lock(&self) -> Result<()> {
        let sql = format!("SELECT pg_advisory_lock({})", self.lock);
        let locked = timeout(LOCK_TIMEOUT, self.client.batch_execute(&sql)).await;
        locked.map_err(|_| anyhow!("timeout: can't acquire database lock"))??;
        Ok(())
    }

    async fn ensure_table(&self) -> Result<()> {
        let sql = "SELECT to_regclass('public.schema_migrations') IS NOT NULL";
        if !self.client.query_one(sql, &[]).await?.get::<_, bool>(0) {
            let sql = "CREATE TABLE IF NOT EXISTS public.schema_migrations \
                (version bigint not null primary key, dirty boolean not null)";
            self.client.batch_execute(sql).await?;
        }
        Ok(())
    }

    pub async fn version(&self) -> Result<Option<(i64, bool)>> {
        let sql = "SELECT version, dirty FROM public.schema_migrations LIMIT 1";
        let row = self.client.query_opt(sql, &[]).await?;
        Ok(row.map(|row| (row.get(0), row.get(1))))
    }

    pub async fn clean_version(&self) -> Result<Option<i64>> {
        match self.version().await? {
            Some((version, true)) => {
                bail!("Dirty database version {version}. Fix and force version.")
            }
            found => Ok(found.map(|(version, _)| version)),
        }
    }

    pub async fn set_version(&mut self, version: Option<i64>, dirty: bool) -> Result<()> {
        let transaction = self.client.transaction().await?;
        transaction
            .batch_execute("TRUNCATE public.schema_migrations")
            .await?;
        if version.is_some() || dirty {
            let sql = "INSERT INTO public.schema_migrations (version, dirty) VALUES ($1, $2)";
            let version = version.unwrap_or(-1);
            transaction.execute(sql, &[&version, &dirty]).await?;
        }
        Ok(transaction.commit().await?)
    }

    pub async fn apply(&mut self, step: &Step) -> Result<()> {
        let sql = step.file.as_ref().map(std::fs::read_to_string);
        let sql = sql.transpose()?.unwrap_or_default();
        self.set_version(step.target, true).await?;
        if let Some(file) = &step.file {
            let applied = self.client.batch_execute(&sql).await;
            applied.map_err(|error| located(&error, &sql, file))?;
        }
        self.set_version(step.target, false).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_covers_the_database_path() {
        let id = lock_id("postgres://u:p@a:5432,b:5432/jammy?sslmode=disable");
        assert_eq!(id, lock_id("postgres://other/jammy"));
        assert_ne!(id, lock_id("postgres://other/postgres"));
    }
}

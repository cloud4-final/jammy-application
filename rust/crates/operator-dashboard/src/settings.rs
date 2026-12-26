use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Result, bail};
use jammy_common::config::{Common, duration, required};
use jammy_common::dbx;
use jammy_common::login::{self, Accounts};
use url::Url;

use crate::sites::{self, Sites};

const STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);

pub struct Users(pub HashMap<String, String>);

pub struct LineageSettings {
    pub origin: String,
    pub email: String,
    pub password_file: String,
}

pub struct FlexSettings {
    pub origin: String,
    pub token_file: String,
    pub site_id: String,
}

pub struct Settings {
    pub users: Users,
    pub secret: Vec<u8>,
    pub upstream: String,
    pub state_max_age: Duration,
    pub grace: Duration,
    pub sites: Sites,
    pub business_portal: String,
    pub recovery_center: String,
    pub settlement_lineage: Option<LineageSettings>,
    pub flex_schedules: Option<FlexSettings>,
    pub session_key: login::Key,
}

impl Users {
    pub fn load(path: &str) -> Result<Self> {
        let users: Option<HashMap<String, String>> = std::fs::read(path)
            .ok()
            .and_then(|data| serde_json::from_slice(&data).ok());
        let valid = |(name, password): (&String, &String)| {
            !name.is_empty() && !name.contains(':') && !password.is_empty()
        };
        match users {
            Some(users) if !users.is_empty() && users.iter().all(valid) => Ok(Self(users)),
            _ => {
                bail!("DASHBOARD_USERS_FILE must contain a non-empty username-to-password mapping")
            }
        }
    }
}

impl Accounts for Users {
    fn password(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }
}

fn origin(name: &str, text: &str) -> Result<String> {
    match Url::parse(text) {
        Ok(url)
            if matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none()
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().unwrap_or_default().is_empty() =>
        {
            Ok(url.origin().ascii_serialization())
        }
        _ => bail!("{name} must be an HTTP(S) origin"),
    }
}

fn optional_origin(name: &str) -> Result<String> {
    match std::env::var(name).unwrap_or_default().as_str() {
        "" => Ok(String::new()),
        text => origin(name, text),
    }
}

fn lineage_settings() -> Result<Option<LineageSettings>> {
    let origin = optional_origin("DASHBOARD_OPENMETADATA_ORIGIN")?;
    if origin.is_empty() {
        return Ok(None);
    }
    let url = Url::parse(&origin)?;
    if url.scheme() != "https" && !matches!(url.host_str(), Some("127.0.0.1" | "[::1]")) {
        bail!("OpenMetadata requires HTTPS or an authenticated local tunnel");
    }
    Ok(Some(LineageSettings {
        origin,
        email: required("DASHBOARD_OPENMETADATA_EMAIL")?,
        password_file: required("DASHBOARD_OPENMETADATA_PASSWORD_FILE")?,
    }))
}

fn flex_settings() -> Result<Option<FlexSettings>> {
    let origin = optional_origin("DASHBOARD_FLEX_ORIGIN")?;
    if origin.is_empty() {
        return Ok(None);
    }
    if Url::parse(&origin)?.scheme() != "https" {
        bail!("The scheduling bridge requires HTTPS");
    }
    Ok(Some(FlexSettings {
        origin,
        token_file: required("DASHBOARD_FLEX_TOKEN_FILE")?,
        site_id: required("SITE_ID")?,
    }))
}

impl Settings {
    pub fn load() -> Result<Self> {
        Ok(Self {
            users: Users::load(&required("DASHBOARD_USERS_FILE")?)?,
            secret: required("DASHBOARD_HMAC_SECRET")?.into_bytes(),
            upstream: origin("INSTRUCTION_API_URL", &required("INSTRUCTION_API_URL")?)?,
            state_max_age: duration("ALLOCATION_STATE_MAX_AGE", "900s")?,
            grace: duration("COMPLIANCE_GRACE_SECONDS", "120")?,
            sites: Sites::new(),
            business_portal: optional_origin("BUSINESS_PORTAL_URL")?,
            recovery_center: optional_origin("RECOVERY_CENTER_ORIGIN")?,
            settlement_lineage: lineage_settings()?,
            flex_schedules: flex_settings()?,
            session_key: login::key("DASHBOARD_SESSION_KEY")?,
        })
    }

    pub fn load_sites(&mut self) {
        let path = std::env::var("DASHBOARD_ASSET_SITES_FILE").unwrap_or_default();
        match sites::load(&path) {
            Ok(sites) => self.sites = sites,
            Err(error) => {
                tracing::warn!(error = format!("{error:#}"), "asset sites unavailable");
            }
        }
    }

    pub fn log(&self, common: &Common) {
        tracing::info!(
            http_port = common.http_port,
            admin_port = common.admin_port,
            users = self.users.0.len(),
            sites = self.sites.len(),
            upstream = self.upstream,
            state_max_age_s = self.state_max_age.as_secs(),
            grace_s = self.grace.as_secs(),
            "operator-dashboard started"
        );
    }
}

pub fn database(settings: dbx::Settings) -> dbx::Settings {
    settings.read_only(STATEMENT_TIMEOUT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_origins() {
        for (text, want) in [
            ("http://instruction-api:8080", "http://instruction-api:8080"),
            ("https://api.example/", "https://api.example"),
            ("http://[::1]:80#", "http://[::1]"),
        ] {
            assert_eq!(origin("URL", text).unwrap(), want);
        }
        for text in [
            "ftp://a",
            "http://",
            "a:8080",
            "http://u@a",
            "http://u:p@a",
            "http://a/v1",
            "http://a?",
            "http://a#x",
        ] {
            assert!(origin("URL", text).is_err(), "{text}");
        }
    }

    #[test]
    fn rejects_invalid_user_files() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("users");
        let load = |data: &str| {
            std::fs::write(&path, data).unwrap();
            Users::load(path.to_str().unwrap())
        };
        for data in [
            "{}",
            "[1]",
            "invalid JSON",
            r#"{"name":""}"#,
            r#"{"a:b":"p"}"#,
            r#"{"":"p"}"#,
            r#"{"user":123}"#,
            r#"{"user":null}"#,
            r#"{"\ud800":"p"}"#,
        ] {
            assert!(load(data).is_err(), "{data}");
        }
        assert!(Users::load("/missing").is_err());
        let users = load(r#"{"a":"old","a":"p"}"#).unwrap();
        assert!(users.accepts("a", b"p"));
        for (name, password) in [("a", "old"), ("a", ""), ("b", "p"), ("b", "")] {
            assert!(!users.accepts(name, password.as_bytes()));
        }
    }
}

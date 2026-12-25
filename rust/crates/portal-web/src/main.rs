use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use http::Uri;
use jammy_common::admin::Admin;
use jammy_common::config::{Common, lookup, positive_duration};
use jammy_common::httpserver::{self, Limits};
use jammy_common::obs::Telemetry;
use jammy_common::{httpclient, lifecycle, login};
use portal_web::history::Cache;
use portal_web::input;
use portal_web::live::{Hub, Object};
use portal_web::portal::{Account, Portal};
use portal_web::sites::{self, Sites};
use portal_web::source::{Copied, MeteringStatus, PublicStatus, Source, Stored, Upstream};
use tokio_util::sync::CancellationToken;
use url::Url;

const LIMITS: Limits = Limits {
    header: Duration::from_secs(5),
    idle: Duration::from_secs(30),
    write: Some(Duration::from_secs(10)),
};

const STREAMS: usize = 3000;

struct Settings {
    common: Common,
    shutdown_timeout: Duration,
    address: String,
    users: HashMap<String, Account>,
    session_key: login::Key,
    status_bucket: String,
    status_prefix: String,
    report_bucket: String,
    report_prefix: String,
    public_status: Option<Uri>,
    status_key: String,
    status_probe_tenant: String,
    live_key: String,
    sites_file: String,
    operator_console: String,
    copy: String,
}

fn variable(name: &str) -> String {
    std::env::var(name).unwrap_or_default()
}

fn needed(name: &str) -> Result<String> {
    let value = variable(name);
    if value.is_empty() {
        bail!("{name} is required");
    }
    Ok(value)
}

fn origin(name: &str) -> Result<String> {
    let text = variable(name);
    if text.is_empty() {
        return Ok(text);
    }
    match Url::parse(&text) {
        Ok(url)
            if matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none()
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none() =>
        {
            Ok(url.origin().ascii_serialization())
        }
        _ => bail!("{name} must be an HTTP(S) origin"),
    }
}

fn is_tenant(text: &str) -> bool {
    let first = text.bytes().next();
    first.is_some_and(|byte| byte.is_ascii_alphanumeric())
        && text.len() <= 128
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
}

async fn accounts(path: &str) -> Result<HashMap<String, Account>> {
    let data = input::read(path).await.context("read portal accounts")?;
    let users: HashMap<String, Account> = match serde_json::from_slice(&data) {
        Ok(users) => users,
        Err(_) => bail!("invalid portal accounts"),
    };
    let valid = |(name, account): (&String, &Account)| {
        !name.is_empty()
            && !name.contains(':')
            && !account.password.is_empty()
            && is_tenant(&account.tenant_id)
    };
    if users.is_empty() || !users.iter().all(valid) {
        bail!("invalid portal accounts");
    }
    Ok(users)
}

impl Settings {
    async fn load() -> Result<Self> {
        let common = Common::load_without_site()?;
        let portal = lookup("PORTAL_PREFIX", "portal")?;
        let status_prefix = jammy_s3::prefix()? + &jammy_s3::normalize_prefix(&portal);
        let address = lookup("PORTAL_LISTEN_ADDR", ":8080")?;
        if address.is_empty() {
            bail!("PORTAL_LISTEN_ADDR must not be empty");
        }
        let Ok(shutdown_timeout) = positive_duration("SHUTDOWN_TIMEOUT_SECONDS", "25") else {
            bail!("invalid SHUTDOWN_TIMEOUT_SECONDS");
        };
        let users = accounts(&needed("PORTAL_USERS_FILE")?).await?;
        let status_probe_tenant = variable("PORTAL_STATUS_PROBE_TENANT");
        if !status_probe_tenant.is_empty()
            && (!is_tenant(&status_probe_tenant)
                || !users
                    .values()
                    .any(|account| account.tenant_id == status_probe_tenant))
        {
            bail!("PORTAL_STATUS_PROBE_TENANT must match a configured test tenant");
        }
        let status_bucket = needed("S3_BUCKET")?;
        needed("S3_ENDPOINT")?;
        let report_bucket = variable("PORTAL_REPORTS_BUCKET");
        let report_prefix = jammy_s3::normalize_prefix(&variable("PORTAL_REPORTS_PREFIX"));
        if !report_prefix.is_empty() && report_bucket.is_empty() {
            bail!("PORTAL_REPORTS_BUCKET is required when reports are configured");
        }
        let public_status = match variable("PUBLIC_STATUS_URL").as_str() {
            "" => None,
            url if url.starts_with("http://") || url.starts_with("https://") => {
                Some(url.parse().context("invalid PUBLIC_STATUS_URL")?)
            }
            _ => bail!("PUBLIC_STATUS_URL must be an http(s) URL"),
        };
        Ok(Self {
            common,
            shutdown_timeout,
            address,
            users,
            session_key: login::key("PORTAL_SESSION_KEY")?,
            status_bucket,
            status_prefix,
            report_bucket,
            report_prefix,
            public_status,
            status_key: variable("PORTAL_PUBLIC_STATUS_KEY"),
            status_probe_tenant,
            live_key: variable("PORTAL_LIVE_KEY"),
            sites_file: variable("PORTAL_ASSET_SITES_FILE"),
            operator_console: origin("OPERATOR_CONSOLE_URL")?,
            copy: origin("PORTAL_COPY_URL")?,
        })
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let settings = match Settings::load().await {
        Ok(settings) => settings,
        Err(error) => {
            eprintln!("{error:#}");
            return ExitCode::FAILURE;
        }
    };
    let timeout = settings.shutdown_timeout;
    lifecycle::run(|stop| run(settings, stop), timeout).await
}

async fn run(settings: Settings, stop: CancellationToken) -> Result<()> {
    let telemetry = Telemetry::setup("portal-web", &settings.common)?;
    let result = serve(settings, &telemetry, stop).await;
    telemetry.shutdown(Duration::from_secs(2)).await;
    result
}

async fn serve(settings: Settings, telemetry: &Telemetry, stop: CancellationToken) -> Result<()> {
    let sites = sites::load(&settings.sites_file)
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(error = format!("{error:#}"), "portal site map disabled");
            Sites::new()
        });
    let source = jammy_s3::connect(None, true).await?;
    let bucket = settings.status_bucket;
    let public_status: Option<Arc<dyn PublicStatus>> = match settings.public_status {
        _ if !settings.status_key.is_empty() => Some(Arc::new(Stored {
            source: source.clone(),
            bucket: bucket.clone(),
            key: settings.status_key,
        })),
        Some(url) => {
            let client = httpclient::new()?;
            Some(Arc::new(Upstream { client, url }))
        }
        None if !settings.status_probe_tenant.is_empty() => Some(Arc::new(MeteringStatus {
            source: Arc::new(source.clone()),
            bucket: bucket.clone(),
            key: format!(
                "{}{}/latest.json",
                settings.status_prefix, settings.status_probe_tenant
            ),
            tenant: settings.status_probe_tenant,
            now: Utc::now,
        })),
        None => None,
    };
    let live = (!settings.live_key.is_empty()).then(|| {
        let object = Object {
            client: source.clone(),
            bucket: bucket.clone(),
            key: settings.live_key,
        };
        let (status, sites) = (public_status.clone(), sites.clone());
        let hub = Hub::new(Box::new(object), status, sites, STREAMS, stop.clone());
        Arc::new(hub)
    });
    let admin = Admin::new(telemetry.metrics.clone());
    let probe = admin.start(settings.common.admin_port).await?;
    let address = match settings.address.strip_prefix(':') {
        Some(port) => format!("0.0.0.0:{port}"),
        None => settings.address.clone(),
    };
    let listener = tokio::net::TcpListener::bind(&address).await?;
    tracing::info!(
        addr = settings.address,
        admin_port = settings.common.admin_port,
        status_prefix = settings.status_prefix,
        reports = !settings.report_prefix.is_empty(),
        accounts = settings.users.len(),
        "portal-web starting"
    );
    if let Some(live) = live.clone() {
        let stop = stop.clone();
        tokio::spawn(async move { stop.run_until_cancelled(live.run()).await });
    }
    let mut source: Arc<dyn Source> = Arc::new(source);
    if !settings.copy.is_empty() {
        source = Arc::new(Copied {
            primary: source,
            client: httpclient::new()?,
            origin: settings.copy,
            bucket: bucket.clone(),
            prefix: settings.status_prefix.clone(),
            rest: Mutex::default(),
        });
    }
    let history = Cache::new(settings.users.len());
    let portal = Portal {
        users: settings.users,
        session_key: settings.session_key,
        source,
        status_bucket: bucket,
        status_prefix: settings.status_prefix,
        report_bucket: settings.report_bucket,
        report_prefix: settings.report_prefix,
        public_status,
        live,
        sites,
        operator_console: settings.operator_console,
        now: Utc::now,
        history,
    };
    let router = portal.router(&telemetry.metrics)?;
    let draining = {
        let stop = stop.clone();
        tokio::spawn(async move {
            stop.cancelled().await;
            admin.set_draining();
        })
    };
    let drain = lifecycle::drain_timeout(settings.shutdown_timeout);
    let result = httpserver::serve(listener, router, LIMITS, stop, drain).await;
    draining.abort();
    probe.shutdown(Duration::from_secs(1)).await;
    result
}

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use instruction_api::api::Api;
use instruction_api::repo::Repo;
use instruction_api::settings::Settings;
use jammy_common::admin::Admin;
use jammy_common::httpserver::{self, Limits};
use jammy_common::obs::Telemetry;
use jammy_common::{dbx, lifecycle};
use tokio_util::sync::CancellationToken;

const LIMITS: Limits = Limits {
    header: Duration::from_secs(5),
    idle: Duration::from_secs(60),
    write: Some(Duration::from_secs(15)),
};

#[tokio::main]
async fn main() -> ExitCode {
    let settings = match Settings::load() {
        Ok(settings) => settings,
        Err(error) => {
            eprintln!("{error:#}");
            return ExitCode::FAILURE;
        }
    };
    let timeout = settings.common.shutdown_timeout;
    lifecycle::run(|stop| run(settings, stop), timeout).await
}

async fn run(settings: Settings, stop: CancellationToken) -> Result<()> {
    let telemetry = Telemetry::setup("instruction-api", &settings.common)?;
    let result = serve(settings, &telemetry, stop).await;
    telemetry.shutdown(Duration::from_secs(5)).await;
    result
}

async fn serve(settings: Settings, telemetry: &Telemetry, stop: CancellationToken) -> Result<()> {
    let pool = dbx::open()?;
    settings.log(pool.status().max_size);
    let common = settings.common;
    let repo = Repo::new(
        pool.clone(),
        &common.site_id,
        settings.control_events,
        settings.fence,
    );
    let api = Api::new(
        settings.auth,
        Arc::new(repo),
        settings.options,
        &telemetry.metrics,
    )?;
    let admin = Admin::new(telemetry.metrics.clone()).check("postgres", move || {
        let pool = pool.clone();
        async move { dbx::ping(&pool, Duration::from_secs(1)).await }
    });
    let probe = admin.start(common.admin_port).await?;
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", common.http_port)).await?;
    let draining = {
        let stop = stop.clone();
        tokio::spawn(async move {
            stop.cancelled().await;
            admin.set_draining();
        })
    };
    let drain = lifecycle::drain_timeout(common.shutdown_timeout);
    let result = httpserver::serve(listener, api.router(), LIMITS, stop, drain).await;
    draining.abort();
    probe.shutdown(Duration::from_secs(1)).await;
    result
}

use std::process::ExitCode;
use std::time::Duration;

use anyhow::Result;
use jammy_common::admin::Admin;
use jammy_common::config::Common;
use jammy_common::httpserver::{self, Limits};
use jammy_common::obs::Telemetry;
use jammy_common::{dbx, lifecycle};
use operator_dashboard::app::App;
use operator_dashboard::settings::{Settings, database};
use tokio_util::sync::CancellationToken;

const LIMITS: Limits = Limits {
    header: Duration::from_secs(5),
    idle: Duration::from_secs(5),
    write: Some(Duration::from_secs(10)),
};

fn load() -> Result<(Common, Settings, dbx::Settings)> {
    Ok((
        Common::load()?,
        Settings::load()?,
        database(dbx::Settings::load()?),
    ))
}

#[tokio::main]
async fn main() -> ExitCode {
    let (common, settings, database) = match load() {
        Ok(settings) => settings,
        Err(error) => {
            eprintln!("{error:#}");
            return ExitCode::FAILURE;
        }
    };
    let timeout = common.shutdown_timeout;
    lifecycle::run(|stop| run(common, settings, database, stop), timeout).await
}

async fn run(
    common: Common,
    settings: Settings,
    database: dbx::Settings,
    stop: CancellationToken,
) -> Result<()> {
    let telemetry = Telemetry::setup("operator-dashboard", &common)?;
    let result = serve(&common, settings, database, &telemetry, stop).await;
    telemetry.shutdown(Duration::from_secs(1)).await;
    result
}

async fn serve(
    common: &Common,
    mut settings: Settings,
    database: dbx::Settings,
    telemetry: &Telemetry,
    stop: CancellationToken,
) -> Result<()> {
    let pool = database.open()?;
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", common.http_port)).await?;
    let admin = {
        let pool = pool.clone();
        Admin::new(telemetry.metrics.clone()).check("postgres", move || {
            let pool = pool.clone();
            async move { dbx::ping(&pool, Duration::from_secs(1)).await }
        })
    };
    let probe = admin.start(common.admin_port).await?;
    settings.load_sites();
    settings.log(common);
    let app = App::new(pool, settings, &telemetry.metrics)?;
    let draining = {
        let stop = stop.clone();
        tokio::spawn(async move {
            stop.cancelled().await;
            admin.set_draining();
        })
    };
    let drain = lifecycle::drain_timeout(common.shutdown_timeout);
    let result = httpserver::serve(listener, app.router(), LIMITS, stop, drain).await;
    draining.abort();
    probe.shutdown(Duration::from_secs(1)).await;
    result
}

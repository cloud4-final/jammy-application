use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use ingest::leasegate::{Database, Gate};
use ingest::server::{Backend, Intake};
use ingest::settings::{BackendSettings, Settings};
use ingest::{sinkdb, sinkjs};
use jammy_common::admin::Admin;
use jammy_common::httpserver::Limits;
use jammy_common::obs::Telemetry;
use jammy_common::{dbx, httpserver, lifecycle, natsx};
use tokio_util::sync::CancellationToken;

const LIMITS: Limits = Limits {
    header: Duration::from_secs(5),
    idle: Duration::from_secs(120),
    write: None,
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
    let telemetry = Telemetry::setup("ingest", &settings.common)?;
    settings.log();
    let timeout = settings.common.shutdown_timeout;
    let result = serve(settings, &telemetry, stop).await;
    telemetry.shutdown(timeout).await;
    result
}

async fn serve(settings: Settings, telemetry: &Telemetry, stop: CancellationToken) -> Result<()> {
    let metrics = &telemetry.metrics;
    let common = settings.common;
    let mut lease = None;
    let mut flex_lease = None;
    let backend: Arc<dyn Backend> = match settings.backend {
        BackendSettings::JetStream {
            options,
            lease_grace,
            flex_lease_max_age,
        } => {
            metrics.nats_events()?;
            if let Some(grace) = lease_grace {
                let source = Database {
                    pool: dbx::open()?,
                    site_id: common.site_id.clone(),
                    active_primary_only: false,
                };
                lease = Some(Gate::new(source, grace));
            }
            if let Some(max_age) = flex_lease_max_age {
                flex_lease = Some(Gate::strict(
                    Database {
                        pool: dbx::open()?,
                        site_id: common.site_id.clone(),
                        active_primary_only: true,
                    },
                    max_age,
                ));
            }
            Arc::new(sinkjs::Sink::new(
                natsx::connect().await?,
                &options,
                metrics,
            )?)
        }
        BackendSettings::Database { fence } => Arc::new(sinkdb::Sink {
            pool: dbx::open()?,
            max_past: settings.intake.gate.max_past,
            fence,
        }),
    };
    let intake = Intake::with_flex_lease(settings.intake, backend, lease, flex_lease, metrics)?;
    let checked = intake.clone();
    let admin =
        Admin::new(metrics.clone()).check("store", move || std::future::ready(checked.ready()));
    let probe = admin.start(common.admin_port).await?;
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", common.http_port)).await?;
    let maintenance = CancellationToken::new();
    let maintained = tokio::spawn(intake.clone().maintain(maintenance.clone()));

    let draining = {
        let (stop, intake) = (stop.clone(), intake.clone());
        tokio::spawn(async move {
            stop.cancelled().await;
            tracing::info!("ingest stopping");
            intake.drain();
            admin.set_draining();
        })
    };
    let result = httpserver::serve(
        listener,
        intake.router(),
        LIMITS,
        stop,
        common.shutdown_timeout,
    )
    .await;
    draining.abort();
    maintenance.cancel();
    let _ = maintained.await;
    probe.shutdown(common.shutdown_timeout).await;
    result
}

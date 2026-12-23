use std::process::ExitCode;
use std::time::Duration;

use anyhow::Result;
use async_nats::jetstream;
use jammy_common::admin::Admin;
use jammy_common::obs::Telemetry;
use jammy_common::{lifecycle, natsx};
use replayer::lease::Dynamo;
use replayer::reconcile;
use replayer::replay::Replayer;
use replayer::settings::Settings;
use tokio_util::sync::CancellationToken;

const AWS_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::main]
async fn main() -> ExitCode {
    let mut arguments = std::env::args().skip(1);
    let command = arguments.next().unwrap_or_default();
    if command == "reconcile" {
        return match reconcile::run(arguments).await {
            Ok(0) => ExitCode::SUCCESS,
            Ok(_) => ExitCode::from(2),
            Err(error) => {
                eprintln!("reconcile: {error:#}");
                ExitCode::FAILURE
            }
        };
    }
    let planned = std::env::var_os("REPLAY_SELECTION_FILE").is_some_and(|path| !path.is_empty());
    if command == "selected" && !planned {
        eprintln!("selected replay requires REPLAY_SELECTION_FILE");
        return ExitCode::FAILURE;
    }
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
    let telemetry = Telemetry::setup("replayer", &settings.common)?;
    let result = replay(&settings, &telemetry, &stop).await;
    telemetry.shutdown(Duration::from_secs(5)).await;
    result
}

async fn replay(
    settings: &Settings,
    telemetry: &Telemetry,
    stop: &CancellationToken,
) -> Result<()> {
    settings.log();
    let admin = Admin::new(telemetry.metrics.clone());
    let probe = admin.start(settings.common.admin_port).await?;
    telemetry.metrics.nats_events()?;
    let client = natsx::connect().await?;
    let domain = settings.selection.as_ref().map(|plan| &plan.domain);
    let jetstream = match domain.filter(|domain| !domain.is_empty()) {
        Some(domain) => jetstream::with_domain(client, domain),
        None => jetstream::new(client),
    };
    let sdk = jammy_s3::single_attempt(AWS_TIMEOUT).await?;
    let key = (&*settings.key.0, &*settings.key.1);
    let table = Dynamo::new(&sdk, &settings.dynamo_endpoint, &settings.table, key);
    let result = async {
        let table = Box::new(table);
        let mut replayer = Replayer::new(&jetstream, settings, table, &telemetry.metrics).await?;
        replayer.run(stop).await
    }
    .await;
    probe.shutdown(Duration::from_secs(1)).await;
    result
}

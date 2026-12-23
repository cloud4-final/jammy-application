use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use jammy_common::admin::Admin;
use jammy_common::kube::{LEASE, Object};
use jammy_common::lease::{Elector, TIMING};
use jammy_common::obs::Telemetry;
use jammy_common::{dbx, lifecycle};
use jammy_s3::Bucket;
use portal_publisher::publish::Publisher;
use portal_publisher::settings::Settings;
use tokio_util::sync::CancellationToken;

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
    let telemetry = Telemetry::setup("portal-publisher", &settings.common)?;
    let result = publish(settings, &telemetry, stop).await;
    telemetry.shutdown(Duration::from_secs(2)).await;
    result
}

async fn publish(settings: Settings, telemetry: &Telemetry, stop: CancellationToken) -> Result<()> {
    let pool = dbx::open()?;
    let bucket = Bucket::new(jammy_s3::connect(None, true).await?, &settings.bucket, 0);
    let mut publisher = Publisher::new(
        Arc::new(pool.clone()),
        Arc::new(bucket.clone()),
        &settings.prefix,
        &telemetry.metrics,
    )?;
    let leases = match &settings.election {
        Some(election) => Some(Object::in_cluster(
            LEASE,
            &election.namespace,
            &election.lease,
        )?),
        None => None,
    };
    let admin = Admin::new(telemetry.metrics.clone())
        .check("postgres", move || {
            let pool = pool.clone();
            async move { dbx::ping(&pool, Duration::from_secs(1)).await }
        })
        .check("s3", move || {
            let head = bucket.client.head_bucket().bucket(&bucket.name).send();
            async move { head.await.is_ok() }
        });
    let probe = admin.start(settings.common.admin_port).await?;
    settings.log();
    let draining = {
        let stop = stop.clone();
        tokio::spawn(async move {
            stop.cancelled().await;
            admin.set_draining();
        })
    };
    let budget = settings.common.shutdown_timeout;
    let drain = budget.saturating_sub(Duration::from_secs(4));
    match leases {
        Some(leases) => {
            let mut elector = Elector::new(leases, &settings.common.instance_id, TIMING);
            let work = async || {
                publisher
                    .run(settings.interval, Duration::ZERO, &stop, Utc::now)
                    .await;
            };
            elector.run(&stop, work).await;
        }
        None => {
            publisher
                .run(settings.interval, drain, &stop, Utc::now)
                .await;
        }
    }
    draining.abort();
    probe.shutdown(Duration::from_secs(1)).await;
    Ok(())
}

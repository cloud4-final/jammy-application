use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use jammy_common::admin::Admin;
use jammy_common::httpserver::{self, Limits};
use jammy_common::kube::{LEASE, Object};
use jammy_common::lease::{Elector, TIMING};
use jammy_common::obs::Telemetry;
use jammy_common::{dbx, lifecycle};
use jammy_s3::{Bucket, Objects};
use portal_publisher::aws::Aws;
use portal_publisher::live::Live;
use portal_publisher::publish::Publisher;
use portal_publisher::settings::Settings;
use tokio_util::sync::CancellationToken;

const LIMITS: Limits = Limits {
    header: Duration::from_secs(5),
    idle: Duration::from_secs(30),
    write: Some(Duration::from_secs(10)),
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
    let telemetry = Telemetry::setup("portal-publisher", &settings.common)?;
    let result = publish(settings, &telemetry, stop).await;
    telemetry.shutdown(Duration::from_secs(2)).await;
    result
}

async fn publish(settings: Settings, telemetry: &Telemetry, stop: CancellationToken) -> Result<()> {
    let pool = dbx::open()?;
    let store = match settings.bucket.as_str() {
        "" => None,
        name => Some(Bucket::new(jammy_s3::connect(None, true).await?, name, 0)),
    };
    let (client, bucket) = match &store {
        Some(store) => (store.client.clone(), settings.bucket.clone()),
        None => {
            let aws = Aws::connect(&settings.aws()?).await?;
            (aws.s3, settings.aws_bucket.clone())
        }
    };
    let mut publisher = Publisher::new(
        Arc::new(pool.clone()),
        store.map(|store| Arc::new(store) as Arc<dyn Objects>),
        &settings.prefix,
        &telemetry.metrics,
    )?;
    if !settings.aws_bucket.is_empty() {
        publisher = publisher.with_aws(settings.target(), &telemetry.metrics)?;
    }
    let mut live = (!settings.live_interval.is_zero())
        .then(|| Live::new(Arc::new(pool.clone()), settings.target()));
    let leases = match &settings.election {
        Some(election) => Some(Object::in_cluster(
            LEASE,
            &election.namespace,
            &election.lease,
        )?),
        None => None,
    };
    let mut admin = Admin::new(telemetry.metrics.clone()).check("postgres", move || {
        let pool = pool.clone();
        async move { dbx::ping(&pool, Duration::from_secs(1)).await }
    });
    if settings.relay_address.is_empty() {
        admin = admin.check("s3", move || {
            let head = client.head_bucket().bucket(&bucket).send();
            async move { head.await.is_ok() }
        });
    }
    let probe = admin.start(settings.common.admin_port).await?;
    if !settings.relay_address.is_empty() {
        let listener = tokio::net::TcpListener::bind(&settings.relay_address).await?;
        let (router, stop) = (settings.relay().router(), stop.clone());
        tokio::spawn(httpserver::serve(
            listener,
            router,
            LIMITS,
            stop,
            Duration::from_secs(2),
        ));
    }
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
    let mut work = async |drain| {
        let publish = publisher.run(settings.interval, drain, &stop, Utc::now);
        let live = async {
            if let Some(live) = &mut live {
                stop.run_until_cancelled(live.run(settings.live_interval))
                    .await;
            }
        };
        tokio::join!(publish, live);
    };
    match leases {
        Some(leases) => {
            let mut elector = Elector::new(leases, &settings.common.instance_id, TIMING);
            elector
                .run(&stop, async || work(Duration::ZERO).await)
                .await;
        }
        None => work(drain).await,
    }
    draining.abort();
    probe.shutdown(Duration::from_secs(1)).await;
    Ok(())
}

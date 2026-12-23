use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use jammy_common::admin::Admin;
use jammy_common::httpserver::{self, Limits};
use jammy_common::kube::{CONFIG_MAP, LEASE, Object};
use jammy_common::lease::{Elector, TIMING};
use jammy_common::obs::Telemetry;
use jammy_common::{httpclient, lifecycle};
use plantsim::forward::Leader;
use plantsim::settings::Settings;
use plantsim::simulator::Simulator;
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
    let telemetry = Telemetry::setup("plantsim", &settings.common)?;
    let result = serve(settings, &telemetry, stop).await;
    telemetry.shutdown(Duration::from_secs(1)).await;
    result
}

async fn serve(settings: Settings, telemetry: &Telemetry, stop: CancellationToken) -> Result<()> {
    let common = &settings.common;
    let mut simulator = Simulator::new(settings.delay, settings.fail_ratio, &telemetry.metrics)?;
    let mut elector = None;
    if let Some(cluster) = &settings.cluster {
        let (namespace, name) = (&cluster.election.namespace, &cluster.election.lease);
        let lease = Object::in_cluster(LEASE, namespace, name)?;
        let state = Object::in_cluster(CONFIG_MAP, namespace, &cluster.state)?;
        let held = Elector::new(lease, &cluster.identity, TIMING);
        let leader = Leader {
            client: httpclient::new()?,
            identity: cluster.identity.clone(),
            holder: held.leader.clone(),
        };
        simulator.follow(Box::new(state), leader);
        elector = Some(held);
    }
    let simulator = Arc::new(simulator);
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", common.http_port)).await?;
    let admin = Admin::new(telemetry.metrics.clone());
    let probe = admin.start(common.admin_port).await?;
    tracing::info!(
        http_port = common.http_port,
        admin_port = common.admin_port,
        "plantsim listening"
    );
    let drain = common
        .shutdown_timeout
        .saturating_sub(Duration::from_secs(5));
    let served = CancellationToken::new();
    let public = async {
        let router = simulator.clone().router();
        let result = httpserver::serve(listener, router, LIMITS, stop.clone(), drain).await;
        served.cancel();
        result
    };
    let election = async {
        if let Some(elector) = &mut elector {
            let work = async || {
                tokio::select! {
                    () = served.cancelled() => {}
                    () = simulator.lead() => {}
                }
            };
            elector.run(&served, work).await;
        }
    };
    let draining = async {
        tokio::select! {
            () = stop.cancelled() => admin.set_draining(),
            () = served.cancelled() => {}
        }
    };
    let (result, (), ()) = tokio::join!(public, election, draining);
    probe.shutdown(Duration::from_secs(1)).await;
    result
}

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::Result;
use async_nats::jetstream;
use jammy_common::admin::Admin;
use jammy_common::obs::Telemetry;
use jammy_common::{httpclient, natsx};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

use crate::aws::{self, Dynamo, Sqs};
use crate::cycle::{self, Cycle, ERROR_BACKOFF};
use crate::dispatch::{Dispatcher, Options};
use crate::drain::Drain;
use crate::leader::Leader;
use crate::lease::Lease;
use crate::metrics::Instruments;
use crate::relay::Relay;
use crate::settings::Settings;

const FENCE_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Clone)]
struct Attempts(Arc<Mutex<Instant>>);

impl Attempts {
    fn mark(&self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Instant::now();
    }

    fn within(&self, limit: Duration) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .elapsed()
            <= limit
    }
}

async fn renew_loop(
    dispatcher: Arc<Dispatcher>,
    requested: Arc<Notify>,
    interval: Duration,
    attempts: Attempts,
) {
    loop {
        attempts.mark();
        let delay = match dispatcher.renew_lease().await {
            Ok(()) => interval,
            Err(error) => {
                tracing::warn!(error = format!("{error:#}"), "Lease renewal failed");
                ERROR_BACKOFF
            }
        };
        let _ = timeout(delay, requested.notified()).await;
    }
}

async fn fence_loop(dispatcher: Arc<Dispatcher>) {
    loop {
        if let Err(error) = dispatcher.fence_if_stale().await {
            tracing::warn!(error = format!("{error:#}"), "Fence publication failed");
        }
        sleep(FENCE_INTERVAL).await;
    }
}

pub async fn run(settings: Settings, stop: CancellationToken) -> Result<()> {
    let telemetry = Telemetry::setup("dispatcher", &settings.common)?;
    let result = serve(settings, &telemetry, stop).await;
    telemetry.shutdown(Duration::from_secs(2)).await;
    result
}

async fn serve(settings: Settings, telemetry: &Telemetry, stop: CancellationToken) -> Result<()> {
    let metrics = &telemetry.metrics;
    let common = &settings.common;
    let pool = settings.database.open()?;
    let leader = Arc::new(Leader::new(pool.clone(), "dispatcher", &common.instance_id));
    let sdk = if settings.lease.is_some() || settings.sqs.is_some() {
        Some(aws::load().await?)
    } else {
        None
    };
    let mut liveness = Duration::MAX;
    let lease = settings.lease.zip(sdk.as_ref()).map(|(lease, sdk)| {
        liveness = lease.liveness;
        let key = (lease.key.0.as_str(), lease.key.1.as_str());
        let table = Dynamo::new(sdk, &lease.endpoint, &lease.table, key);
        Arc::new(Lease::new(Box::new(table), lease.options))
    });
    let instruments = Instruments::new(metrics)?;
    let control_events = settings.control_events.is_some();
    let dispatcher = Arc::new(Dispatcher::new(
        leader.clone(),
        lease.clone(),
        httpclient::new()?,
        instruments.clone(),
        Options {
            gateway_url: settings.gateway_url,
            command_timeout: settings.command_timeout,
            state_max_age: settings.state_max_age,
            ranking: settings.ranking,
            min_remaining: settings.grace,
            control_events,
            site_id: common.site_id.clone(),
            clock: Arc::new(Instant::now),
        },
    )?);
    let drain = match settings.sqs.zip(sdk.as_ref()) {
        Some((sqs, sdk)) => {
            let queue = Box::new(Sqs::new(sdk, &sqs.endpoint, &sqs.url));
            let (leader, dispatcher) = (leader.clone(), dispatcher.clone());
            let drain = Drain::new(queue, leader, dispatcher, sqs.auth, control_events, metrics)?;
            Some(Arc::new(drain))
        }
        None => None,
    };
    let mut cycle = Cycle::new(
        leader.clone(),
        dispatcher.clone(),
        instruments,
        cycle::Settings {
            poll: settings.poll,
            timeout: settings.cycle_timeout,
            grace: settings.grace,
            tolerance: settings.tolerance,
        },
    );

    let attempts = Attempts(Arc::new(Mutex::new(Instant::now())));
    let mut admin = Admin::new(metrics.clone())
        .live({
            let attempts = attempts.clone();
            move || attempts.within(liveness)
        })
        .check("postgres", {
            let leader = leader.clone();
            move || {
                let leader = leader.clone();
                async move { leader.ready().await }
            }
        })
        .check("lease", {
            let lease = lease.clone();
            move || {
                let lease = lease.clone();
                async move {
                    match lease {
                        Some(lease) => lease.ready().await,
                        None => true,
                    }
                }
            }
        });
    if let Some(drain) = &drain {
        let drain = drain.clone();
        admin = admin.check("sqs", move || {
            let drain = drain.clone();
            async move { drain.ready().await }
        });
    }
    let probe = admin.start(common.admin_port).await?;

    let mut background = JoinSet::new();
    background.spawn({
        let stop = stop.clone();
        async move {
            stop.cancelled().await;
            admin.set_draining();
        }
    });
    if let Some(lease) = &lease {
        let interval = lease.renew_interval() / 2;
        let requested = cycle.renew.clone();
        background.spawn(renew_loop(
            dispatcher.clone(),
            requested,
            interval,
            attempts,
        ));
        background.spawn(fence_loop(dispatcher.clone()));
    }
    if let Some(drain) = drain {
        let stop = stop.clone();
        background.spawn(async move {
            stop.run_until_cancelled(drain.run(settings.poll)).await;
        });
    }
    if let Some(events) = settings.control_events {
        metrics.nats_events()?;
        let jetstream = jetstream::new(natsx::connect().await?);
        let active = Box::new(move || dispatcher.lease_state().active);
        let relay = Relay::new(pool, jetstream, events, active, metrics)?;
        let stop = stop.clone();
        background.spawn(async move {
            stop.run_until_cancelled(relay.run()).await;
        });
    }

    let grace = common
        .shutdown_timeout
        .saturating_sub(Duration::from_secs(1));
    let expired = async {
        stop.cancelled().await;
        sleep(grace).await;
    };
    tokio::select! {
        () = cycle.run(&stop) => {}
        () = expired => {}
    }
    background.shutdown().await;
    leader.release(None).await;
    probe.shutdown(Duration::from_secs(1)).await;
    Ok(())
}

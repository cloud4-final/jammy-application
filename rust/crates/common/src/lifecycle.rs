use std::future::Future;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Result, bail};
use tokio::signal::unix::{SignalKind, signal};
use tokio_util::sync::CancellationToken;

pub async fn run<F, Fut>(main: F, timeout: Duration) -> ExitCode
where
    F: FnOnce(CancellationToken) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    match run_main(main, timeout).await {
        Ok(()) => {
            tracing::info!("shutdown complete");
            ExitCode::SUCCESS
        }
        Err(error) => {
            tracing::error!(error = format!("{error:#}"), "service stopped");
            ExitCode::FAILURE
        }
    }
}

async fn run_main<F, Fut>(main: F, timeout: Duration) -> Result<()>
where
    F: FnOnce(CancellationToken) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let token = CancellationToken::new();
    let service = main(token.clone());
    tokio::pin!(service);
    tokio::select! {
        result = &mut service => return result,
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
    tracing::info!(timeout = format!("{timeout:?}"), "shutdown signal received");
    token.cancel();
    match tokio::time::timeout(timeout, service).await {
        Ok(result) => result,
        Err(_) => bail!("shutdown deadline exceeded"),
    }
}

pub fn drain_timeout(shutdown: Duration) -> Duration {
    if shutdown > Duration::from_secs(2) {
        shutdown - Duration::from_secs(1)
    } else {
        shutdown / 2
    }
}

use std::process::ExitCode;

use dispatcher::service;
use dispatcher::settings::Settings;
use jammy_common::lifecycle;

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
    lifecycle::run(|stop| service::run(settings, stop), timeout).await
}

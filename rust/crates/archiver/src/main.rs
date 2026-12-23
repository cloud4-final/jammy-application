use std::process::ExitCode;

use archiver::force;
use archiver::run::run;
use archiver::settings::Settings;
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
    let mut arguments = std::env::args().skip(1);
    if arguments.next().as_deref() == Some("seal") {
        let arguments: Vec<_> = arguments.collect();
        return match force::command(&settings, &arguments).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error:#}");
                ExitCode::FAILURE
            }
        };
    }
    let timeout = settings.common.shutdown_timeout;
    lifecycle::run(|stop| run(settings, stop), timeout).await
}

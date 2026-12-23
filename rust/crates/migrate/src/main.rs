use std::path::Path;
use std::process::ExitCode;
use std::time::Instant;

use anyhow::{Context, Result, anyhow, bail};
use jammy_common::flags;
use migrate::database::{Database, url};
use migrate::plan::{Command, read, steps};

const USAGE: &str = "usage: migrate -path DIR [-database URL] up [N] | down N | down -all | goto V | force V | version";

fn count(arguments: &[String]) -> Result<Option<usize>> {
    match arguments {
        [] => Ok(None),
        [limit] => Ok(Some(limit.parse().context("can't read limit argument N")?)),
        _ => bail!("too many arguments"),
    }
}

fn version(arguments: &[String]) -> Result<i64> {
    let version = arguments.first().context("please specify version V")?;
    version.parse().context("can't read version argument V")
}

async fn migrate(arguments: Vec<String>) -> Result<()> {
    let (mut flags, arguments) = flags::parse(arguments, &["path", "source", "database"])?;
    let (command, arguments) = arguments.split_first().context(USAGE)?;
    let mut forced = None;
    let command = match command.as_str() {
        "up" => Some(Command::Up(count(arguments)?)),
        "down" if arguments == ["-all"] => Some(Command::Down(None)),
        "down" => {
            let limit = count(arguments)?.context("down needs N or -all")?;
            Some(Command::Down(Some(limit)))
        }
        "goto" => Some(Command::Goto(version(arguments)?)),
        "force" => {
            forced = Some(version(arguments)?);
            None
        }
        "version" => None,
        _ => bail!(USAGE),
    };
    let source = flags.remove("source");
    let source = source.map(|url| url.trim_start_matches("file://").to_owned());
    let directory = source.or_else(|| flags.remove("path"));
    let url = url(flags.remove("database"))?;
    let Some(command) = command else {
        return administer(&url, forced).await;
    };
    let directory = directory.context("-path is required")?;
    let migrations = read(Path::new(&directory))?;
    let mut database = Database::open(&url).await?;
    let steps = steps(&migrations, database.clean_version().await?, command)?;
    if steps.is_empty() {
        eprintln!("no change");
    }
    for step in &steps {
        let started = Instant::now();
        database.apply(step).await?;
        eprintln!("{} ({:?})", step.label, started.elapsed());
    }
    Ok(())
}

async fn administer(url: &str, forced: Option<i64>) -> Result<()> {
    let mut database = Database::open(url).await?;
    if let Some(version) = forced {
        if version < -1 {
            bail!("argument V must be >= -1");
        }
        let version = (version >= 0).then_some(version);
        return database.set_version(version, false).await;
    }
    let (version, dirty) = database
        .version()
        .await?
        .ok_or_else(|| anyhow!("no migration"))?;
    eprintln!("{version}{}", if dirty { " (dirty)" } else { "" });
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    if matches!(&*arguments, [flag] if flag == "-version" || flag == "--version") {
        eprintln!("{}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    match migrate(arguments).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

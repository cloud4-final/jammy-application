use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result};
use jammy_common::flags;
use jammy_common::httpserver::{self, Limits};
use ssh_login::Login;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const USAGE: &str = "usage: ssh-login -dashboard URL -portal URL [-dashboard-addr HOST:PORT] [-portal-addr HOST:PORT]";
const LIMITS: Limits = Limits {
    header: Duration::from_secs(5),
    idle: Duration::from_secs(45),
    write: Some(Duration::from_secs(20)),
};

struct Site {
    login: Login,
    address: String,
}

fn site(
    title: &'static str,
    cookie: &'static str,
    upstream: Option<String>,
    address: Option<String>,
    fallback: (&str, &str),
) -> Result<Site> {
    let configured = || {
        std::env::var(fallback.0)
            .ok()
            .filter(|text| !text.is_empty())
    };
    Ok(Site {
        login: Login::new(title, cookie, &upstream.unwrap_or_default())?,
        address: address
            .or_else(configured)
            .unwrap_or_else(|| fallback.1.to_owned()),
    })
}

async fn listen(address: &str) -> Result<TcpListener> {
    let mut found = tokio::net::lookup_host(address).await?;
    let found = found.find(|address| address.is_ipv4());
    let found = found.with_context(|| format!("{address} is not an IPv4 address"))?;
    TcpListener::bind(found)
        .await
        .with_context(|| format!("listen on {address}"))
}

async fn run(sites: [Site; 2]) -> Result<()> {
    let mut servers = Vec::new();
    for site in sites {
        let listener = listen(&site.address).await?;
        println!("listening on http://{}", listener.local_addr()?);
        servers.push((listener, site.login.router()));
    }
    let serve = |(listener, router)| {
        let stop = CancellationToken::new();
        httpserver::serve(listener, router, LIMITS, stop, Duration::ZERO)
    };
    let mut servers = servers.into_iter().map(serve);
    let (dashboard, portal) = (servers.next(), servers.next());
    tokio::try_join!(
        dashboard.expect("two servers"),
        portal.expect("two servers")
    )?;
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    if matches!(&*arguments, [flag] if flag.trim_start_matches('-') == "help" || flag == "-h") {
        eprintln!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    let known = ["dashboard", "portal", "dashboard-addr", "portal-addr"];
    let mut flags = match flags::parse(arguments, &known) {
        Ok((flags, _)) => flags,
        Err(error) => {
            eprintln!("{error}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let dashboard = site(
        "JAMMY 운영자 대시보드",
        "jammy_dashboard_session",
        flags.remove("dashboard"),
        flags.remove("dashboard-addr"),
        ("SSH_LOGIN_DASHBOARD_ADDR", "127.0.0.1:18081"),
    );
    let portal = site(
        "JAMMY 사업자 포털",
        "jammy_portal_session",
        flags.remove("portal"),
        flags.remove("portal-addr"),
        ("SSH_LOGIN_PORTAL_ADDR", "127.0.0.1:18082"),
    );
    let result = async { run([dashboard?, portal?]).await };
    if let Err(error) = result.await {
        eprintln!("{error:#}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

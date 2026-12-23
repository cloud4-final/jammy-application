use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow, bail};
use async_nats::{Client, ConnectOptions, Event, ServerAddr};
use percent_encoding::percent_decode_str;

use crate::config::{lookup, parse_bool};
use crate::obs::count_nats_event;

static DISCONNECTED: AtomicBool = AtomicBool::new(false);

pub fn validate_url(endpoint: &str) -> Result<Vec<ServerAddr>> {
    let invalid = || anyhow!("invalid NATS_URL");
    let mut websocket = None;
    let mut servers = Vec::new();
    for raw in endpoint.split(',') {
        let parsed = url::Url::parse(raw.trim()).map_err(|_| invalid())?;
        if parsed
            .host_str()
            .is_none_or(|host| host.is_empty() || host.contains(char::is_whitespace))
            || parsed.port() == Some(0)
        {
            return Err(invalid());
        }
        let is_websocket = match parsed.scheme() {
            "nats" | "tls" => false,
            "ws" | "wss" => true,
            _ => return Err(invalid()),
        };
        if *websocket.get_or_insert(is_websocket) != is_websocket {
            return Err(invalid());
        }
        servers.push(raw.trim().parse().map_err(|_| invalid())?);
    }
    Ok(servers)
}

fn authenticate(options: ConnectOptions, servers: &[ServerAddr]) -> Result<ConnectOptions> {
    let account = |server: &ServerAddr| {
        let decode = |part: &str| percent_decode_str(part).decode_utf8_lossy().into_owned();
        (server.username().map(decode), server.password().map(decode))
    };
    let first = servers.first().map(account).unwrap_or_default();
    if servers.iter().any(|server| account(server) != first) {
        bail!("invalid NATS_URL: every server must use the same account");
    }
    Ok(match first {
        (Some(user), Some(password)) => options.user_and_password(user, password),
        (Some(token), None) => options.token(token),
        (None, _) => options,
    })
}

fn client_name() -> String {
    std::env::var("OTEL_SERVICE_NAME")
        .ok()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| {
            std::env::args()
                .next()
                .and_then(|path| {
                    Path::new(&path)
                        .file_name()
                        .map(|name| name.to_string_lossy().into_owned())
                })
                .unwrap_or_default()
        })
}

fn reconnect_delay(attempts: usize) -> Duration {
    if attempts <= 1 {
        return Duration::ZERO;
    }
    let jitter = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| u64::from(elapsed.subsec_nanos()) % 250);
    Duration::from_millis(250 + jitter)
}

pub async fn connect() -> Result<Client> {
    let endpoint = lookup("NATS_URL", "")?;
    if endpoint.is_empty() {
        bail!("NATS_URL is required");
    }
    let servers = validate_url(&endpoint)?;
    let ordered = parse_bool(&lookup("NATS_DONT_RANDOMIZE", "false")?)
        .map_err(|error| anyhow!("invalid NATS_DONT_RANDOMIZE: {error}"))?;
    let mut options = ConnectOptions::new()
        .name(client_name())
        .retry_on_initial_connect()
        .max_reconnects(None)
        .reconnect_delay_callback(reconnect_delay)
        .event_callback(|event| async move {
            match event {
                Event::Disconnected => {
                    DISCONNECTED.store(true, Ordering::Relaxed);
                    count_nats_event("disconnect");
                    tracing::warn!(target: "jammy", "nats disconnected");
                }
                Event::Connected if DISCONNECTED.swap(false, Ordering::Relaxed) => {
                    count_nats_event("reconnect");
                    tracing::info!(target: "jammy", "nats reconnected");
                }
                Event::Closed => {
                    count_nats_event("closed");
                    tracing::info!(target: "jammy", "nats connection closed");
                }
                Event::ServerError(_) | Event::ClientError(_) | Event::SlowConsumer(_) => {
                    count_nats_event("error");
                    tracing::warn!(target: "jammy", error = %event, "nats async error");
                }
                _ => {}
            }
        });
    options = authenticate(options, &servers)?;
    if ordered {
        options = options.retain_servers_order();
    }
    if let Some(path) = std::env::var_os("NATS_CREDS_FILE").filter(|path| !path.is_empty()) {
        options = options.credentials_file(path).await?;
    }
    Ok(options.connect(servers).await?)
}

pub fn connected(client: &Client) -> bool {
    client.connection_state() == async_nats::connection::State::Connected
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_endpoints() {
        for endpoint in [
            "",
            "localhost:4222",
            "http://host",
            "nats://",
            "nats://a:0",
            "nats://a,ws://b",
            "nats://a,",
        ] {
            assert!(validate_url(endpoint).is_err(), "{endpoint}");
        }
        assert_eq!(validate_url("nats://a:4222, tls://b").unwrap().len(), 2);
    }

    #[test]
    fn rejects_servers_with_different_accounts() {
        for endpoint in ["nats://u:p@a,nats://b", "nats://u:p@a,nats://u:q@b"] {
            let servers = validate_url(endpoint).unwrap();
            assert!(
                authenticate(ConnectOptions::new(), &servers).is_err(),
                "{endpoint}"
            );
        }
    }

    #[tokio::test]
    async fn signs_in_with_the_account_in_the_url() {
        for (args, account) in [
            (
                &["--user", "jammy", "--pass", "p@ss/1"][..],
                "jammy:p%40ss%2F1@",
            ),
            (&["--auth", "t@ken"][..], "t%40ken@"),
        ] {
            let broker = testkit::Container::run(
                &[&["-p", "127.0.0.1::4222", "nats:2.15.3"], args].concat(),
            );
            let address = broker.address("4222");
            let servers = validate_url(&format!("nats://{account}{address}")).unwrap();
            let mut client = None;
            testkit::eventually("nats", async || {
                let options = authenticate(ConnectOptions::new(), &servers).unwrap();
                client = options.connect(servers.clone()).await.ok();
                client.is_some()
            })
            .await;
            client.unwrap().flush().await.unwrap();
            let bare = validate_url(&format!("nats://{address}")).unwrap();
            let options = authenticate(ConnectOptions::new(), &bare).unwrap();
            assert!(options.connect(bare).await.is_err());
        }
    }
}

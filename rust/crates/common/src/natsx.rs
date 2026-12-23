use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow, bail};
use async_nats::{Client, ConnectOptions, Event, ServerAddr};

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
}

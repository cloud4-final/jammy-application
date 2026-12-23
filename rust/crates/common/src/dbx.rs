use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use deadpool_postgres::{
    Hook, HookError, Manager, ManagerConfig, Object, Pool, RecyclingMethod, Runtime,
};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio_postgres::config::SslMode;
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::config::lookup;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const KEEPALIVE: Duration = Duration::from_secs(5);
const TCP_USER_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct Settings {
    config: tokio_postgres::Config,
    tls: MakeRustlsConnect,
    max: usize,
    session: Option<String>,
}

#[derive(Debug)]
struct Unverified(Arc<CryptoProvider>);

impl ServerCertVerifier for Unverified {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            signed,
            &self.0.signature_verification_algorithms,
        )
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            signed,
            &self.0.signature_verification_algorithms,
        )
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

fn split_tls_options(raw: &str) -> Result<(String, String, Option<String>)> {
    let Some((base, query)) = raw.split_once('?') else {
        return Ok((raw.to_owned(), "prefer".into(), None));
    };
    let (mut mode, mut root, mut kept) = ("prefer".to_owned(), None, Vec::new());
    for pair in query.split('&') {
        let (_, value) = url::form_urlencoded::parse(pair.as_bytes())
            .next()
            .unwrap_or_default();
        match pair.split('=').next().unwrap_or_default() {
            "sslmode" => mode = value.into_owned(),
            "sslrootcert" => root = Some(value.into_owned()),
            _ => kept.push(pair),
        }
    }
    let url = if kept.is_empty() {
        base.to_owned()
    } else {
        format!("{base}?{}", kept.join("&"))
    };
    Ok((url, mode, root))
}

fn tls_config(verify: bool, root: Option<&str>) -> Result<ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?;
    if !verify {
        return Ok(builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Unverified(provider)))
            .with_no_client_auth());
    }
    let mut roots = RootCertStore::empty();
    let path = root.ok_or_else(|| anyhow!("sslrootcert is required"))?;
    for certificate in CertificateDer::pem_file_iter(path)? {
        roots.add(certificate?)?;
    }
    Ok(builder.with_root_certificates(roots).with_no_client_auth())
}

impl Settings {
    pub fn load() -> Result<Self> {
        let raw = lookup("DATABASE_URL", "")?;
        if raw.is_empty() {
            bail!("DATABASE_URL is required");
        }
        let min = lookup("DB_POOL_MIN", "1")?
            .parse::<u32>()
            .map_err(|_| anyhow!("invalid DB_POOL_MIN"))?;
        let max = match lookup("DB_POOL_MAX", "10")?.parse::<u32>() {
            Ok(max) if max > 0 && max >= min => max,
            _ => bail!("DB_POOL_MAX must be positive and at least DB_POOL_MIN"),
        };
        Self::parse(&raw, max as usize)
    }

    pub fn parse(raw: &str, max: usize) -> Result<Self> {
        let invalid = |_| anyhow!("invalid DATABASE_URL");
        let (url, mode, root) = split_tls_options(raw)?;
        let mut config: tokio_postgres::Config = url.parse().map_err(invalid)?;
        let (ssl, verify) = match mode.as_str() {
            "disable" => (SslMode::Disable, false),
            "allow" | "prefer" => (SslMode::Prefer, false),
            "require" => (SslMode::Require, root.is_some()),
            "verify-ca" | "verify-full" => (SslMode::Require, true),
            _ => bail!("invalid DATABASE_URL"),
        };
        config.ssl_mode(ssl);
        if config.get_connect_timeout().is_none() {
            config.connect_timeout(CONNECT_TIMEOUT);
        }
        config
            .keepalives(true)
            .keepalives_idle(KEEPALIVE)
            .keepalives_interval(KEEPALIVE)
            .keepalives_retries(3)
            .tcp_user_timeout(TCP_USER_TIMEOUT);
        let tls =
            tls_config(verify, root.as_deref()).map_err(|_| anyhow!("invalid DATABASE_URL"))?;
        Ok(Self {
            config,
            tls: MakeRustlsConnect::new(tls),
            max,
            session: None,
        })
    }

    pub fn options(mut self, options: &str) -> Self {
        self.config.options(options);
        self
    }

    pub fn read_only(mut self, statement_timeout: Duration) -> Self {
        self.session = Some(format!(
            "SET default_transaction_read_only = on; SET statement_timeout = {}",
            statement_timeout.as_millis()
        ));
        self
    }

    pub fn open(self) -> Result<Pool> {
        let recycling_method = if self.session.is_some() {
            RecyclingMethod::Verified
        } else {
            RecyclingMethod::Fast
        };
        let config = ManagerConfig { recycling_method };
        let manager = Manager::from_config(self.config, self.tls, config);
        let mut builder = Pool::builder(manager)
            .max_size(self.max)
            .runtime(Runtime::Tokio1)
            .create_timeout(Some(Duration::from_secs(10)));
        if let Some(session) = self.session {
            builder = builder
                .recycle_timeout(Some(Duration::from_secs(1)))
                .post_create(Hook::async_fn(move |client, _| {
                    let session = session.clone();
                    Box::pin(async move {
                        let ready = client.batch_execute(&session).await;
                        ready.map_err(HookError::Backend)
                    })
                }));
        }
        Ok(builder.build()?)
    }
}

pub fn open() -> Result<Pool> {
    Settings::load()?.open()
}

pub struct Checkout(Option<Object>);

impl Checkout {
    pub async fn new(pool: &Pool, timeout: Duration) -> Result<Self> {
        let client = tokio::time::timeout(timeout, pool.get())
            .await
            .map_err(|_| anyhow!("database connection acquire timed out"))??;
        Ok(Self(Some(client)))
    }

    pub fn keep(mut self) {
        self.0.take();
    }
}

impl Deref for Checkout {
    type Target = Object;
    fn deref(&self) -> &Object {
        self.0.as_ref().expect("connection is held until keep")
    }
}

impl DerefMut for Checkout {
    fn deref_mut(&mut self) -> &mut Object {
        self.0.as_mut().expect("connection is held until keep")
    }
}

impl Drop for Checkout {
    fn drop(&mut self) {
        if let Some(client) = self.0.take() {
            drop(Object::take(client));
        }
    }
}

pub async fn ping(pool: &Pool, timeout: Duration) -> bool {
    let check = async {
        let client = Checkout::new(pool, timeout).await.ok()?;
        client.simple_query("SELECT 1").await.ok()?;
        client.keep();
        Some(())
    };
    matches!(tokio::time::timeout(timeout, check).await, Ok(Some(())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_multi_host_and_tls_modes() {
        let base = "postgres://u:p@a:5432,b:5433/db?target_session_attrs=read-write";
        for mode in ["disable", "prefer", "require"] {
            let settings = Settings::parse(&format!("{base}&sslmode={mode}"), 1).unwrap();
            assert_eq!(settings.config.get_hosts().len(), 2);
        }
        assert!(Settings::parse(&format!("{base}&sslmode=verify-full"), 1).is_err());
        assert!(Settings::parse(&format!("{base}&sslmode=bogus"), 1).is_err());
        assert!(Settings::parse("http://nope", 1).is_err());
    }
}

use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use deadpool_postgres::{
    Hook, HookError, Manager, ManagerConfig, Object, Pool, RecyclingMethod, Runtime, WeakPool,
};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use tokio_postgres::config::SslMode;
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::config::lookup;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const KEEPALIVE: Duration = Duration::from_secs(5);
const TCP_USER_TIMEOUT: Duration = Duration::from_secs(10);
const HEALTH_CHECK: Duration = Duration::from_secs(5);
const MAX_LIFETIME: Duration = Duration::from_secs(30 * 60);

#[derive(Clone)]
pub struct Settings {
    config: tokio_postgres::Config,
    tls: MakeRustlsConnect,
    min: usize,
    max: usize,
    session: Option<String>,
}

#[derive(Clone, Copy, PartialEq)]
enum Verify {
    None,
    Authority,
    Full,
}

#[derive(Debug)]
struct AnyName(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for AnyName {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let verified = self
            .0
            .verify_server_cert(end_entity, intermediates, name, ocsp, now);
        match verified {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            verified => verified,
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, signed)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, signed)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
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

fn roots(path: Option<&str>) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    let Some(path) = path else {
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        return Ok(roots);
    };
    for certificate in CertificateDer::pem_file_iter(path)? {
        roots.add(certificate?)?;
    }
    Ok(roots)
}

fn tls_config(verify: Verify, root: Option<&str>) -> Result<ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?;
    let verifier: Arc<dyn ServerCertVerifier> = match verify {
        Verify::None => Arc::new(Unverified(provider)),
        Verify::Authority => Arc::new(AnyName(
            WebPkiServerVerifier::builder_with_provider(Arc::new(roots(root)?), provider)
                .build()?,
        )),
        Verify::Full => {
            return Ok(builder
                .with_root_certificates(roots(root)?)
                .with_no_client_auth());
        }
    };
    Ok(builder
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth())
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
        let mut settings = Self::parse(&raw, max as usize)?;
        settings.min = min as usize;
        Ok(settings)
    }

    pub fn parse(raw: &str, max: usize) -> Result<Self> {
        let invalid = |_| anyhow!("invalid DATABASE_URL");
        let (url, mode, root) = split_tls_options(raw)?;
        let mut config: tokio_postgres::Config = url.parse().map_err(invalid)?;
        let (ssl, verify) = match mode.as_str() {
            "disable" => (SslMode::Disable, Verify::None),
            "allow" | "prefer" => (SslMode::Prefer, Verify::None),
            "require" if root.is_none() => (SslMode::Require, Verify::None),
            "require" | "verify-ca" => (SslMode::Require, Verify::Authority),
            "verify-full" => (SslMode::Require, Verify::Full),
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
            min: 0,
            max,
            session: None,
        })
    }

    pub fn max(&self) -> usize {
        self.max
    }

    pub fn options(mut self, options: &str) -> Self {
        self.config.options(options);
        self
    }

    pub fn read_only(mut self, statement_timeout: Duration) -> Self {
        if self.config.get_options().is_some() {
            self.config.options("");
        }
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
        let pool = builder.build()?;
        tokio::spawn(maintain(pool.weak(), self.min));
        Ok(pool)
    }
}

async fn maintain(pool: WeakPool, min: usize) {
    let mut ticks = tokio::time::interval(HEALTH_CHECK);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        let Some(pool) = pool.upgrade() else { return };
        if pool.is_closed() {
            return;
        }
        pool.retain(|client, metrics| !client.is_closed() && metrics.age() < MAX_LIFETIME);
        refill(&pool, min).await;
    }
}

async fn refill(pool: &Pool, min: usize) {
    let status = pool.status();
    let missing = min.saturating_sub(status.size);
    if missing == 0 {
        return;
    }
    let opened = (0..status.available + missing).map(|_| async {
        if let Ok(client) = Checkout::new(pool, HEALTH_CHECK).await {
            tokio::task::yield_now().await;
            client.keep();
        }
    });
    futures::future::join_all(opened).await;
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
        for mode in ["verify-ca", "verify-full"] {
            Settings::parse(&format!("{base}&sslmode={mode}"), 1).unwrap();
            let missing = format!("{base}&sslmode={mode}&sslrootcert=/missing");
            assert!(Settings::parse(&missing, 1).is_err());
        }
        assert!(Settings::parse(&format!("{base}&sslmode=bogus"), 1).is_err());
        assert!(Settings::parse("http://nope", 1).is_err());
    }

    #[tokio::test]
    async fn refills_the_pool_beside_idle_connections() {
        let database = testkit::Database::empty().await;
        for read_only in [false, true] {
            let mut settings = Settings::parse(&database.url, 8).unwrap();
            if read_only {
                settings = settings.read_only(Duration::from_secs(5));
            }
            let pool = settings.open().unwrap();
            drop(pool.get().await.unwrap());
            assert_eq!(pool.status().size, 1);
            refill(&pool, 4).await;
            let status = pool.status();
            assert_eq!((status.size, status.available), (4, 4));
            refill(&pool, 4).await;
            assert_eq!(pool.status().size, 4);
        }
    }
}

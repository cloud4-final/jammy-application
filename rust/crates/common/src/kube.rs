use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use rustls::{ClientConfig, RootCertStore};
use serde_json::{Value, json};

use crate::lease::LeaseApi;

const ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
pub struct Kind {
    version: &'static str,
    name: &'static str,
    path: &'static str,
    plural: &'static str,
}

pub const LEASE: Kind = Kind {
    version: "coordination.k8s.io/v1",
    name: "Lease",
    path: "apis/coordination.k8s.io/v1",
    plural: "leases",
};

pub const CONFIG_MAP: Kind = Kind {
    version: "v1",
    name: "ConfigMap",
    path: "api/v1",
    plural: "configmaps",
};

pub struct Object {
    client: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
    kind: Kind,
    collection: String,
    name: String,
    token: PathBuf,
}

impl Object {
    pub fn in_cluster(kind: Kind, namespace: &str, name: &str) -> Result<Self> {
        let variable = |name: &str| {
            std::env::var(name)
                .ok()
                .filter(|value| !value.is_empty())
                .with_context(|| format!("{name} is not set: not running in a cluster"))
        };
        let host = variable("KUBERNETES_SERVICE_HOST")?;
        let port = variable("KUBERNETES_SERVICE_PORT")?;
        let host = if host.contains(':') {
            format!("[{host}]")
        } else {
            host
        };
        let account = PathBuf::from(ACCOUNT);
        let server = format!("https://{host}:{port}");
        Self::new(kind, &server, account, namespace, name)
    }

    pub fn new(
        kind: Kind,
        server: &str,
        account: PathBuf,
        namespace: &str,
        name: &str,
    ) -> Result<Self> {
        let mut roots = RootCertStore::empty();
        for certificate in CertificateDer::pem_file_iter(account.join("ca.crt"))? {
            roots.add(certificate?)?;
        }
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let tls = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let https = HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_only()
            .enable_http1()
            .build();
        Ok(Self {
            client: Client::builder(TokioExecutor::new()).build(https),
            collection: format!(
                "{server}/{}/namespaces/{namespace}/{}",
                kind.path, kind.plural
            ),
            kind,
            name: name.to_owned(),
            token: account.join("token"),
        })
    }

    async fn call(
        &self,
        method: Method,
        url: &str,
        body: Option<&Value>,
    ) -> Result<(StatusCode, Value)> {
        let token = tokio::fs::read_to_string(&self.token).await?;
        let body = body.map(serde_json::to_vec).transpose()?;
        let request = Request::builder()
            .method(method)
            .uri(url)
            .header(header::AUTHORIZATION, format!("Bearer {}", token.trim()))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "application/json")
            .body(Full::from(body.unwrap_or_default()))?;
        let exchange = async {
            let response = self.client.request(request).await?;
            let status = response.status();
            let body = response.into_body().collect().await?.to_bytes();
            Ok::<_, anyhow::Error>((status, body))
        };
        let (status, body) = tokio::time::timeout(REQUEST_TIMEOUT, exchange)
            .await
            .context("Kubernetes API request timed out")??;
        let document = serde_json::from_slice(&body).unwrap_or_default();
        Ok((status, document))
    }
}

fn accepted((status, document): (StatusCode, Value)) -> Result<Value> {
    if !status.is_success() {
        let message = document["message"].as_str().unwrap_or_default();
        bail!("Kubernetes API returned {status}: {message}");
    }
    Ok(document)
}

impl Object {
    pub async fn get(&self) -> Result<Option<Value>> {
        let url = format!("{}/{}", self.collection, self.name);
        let response = self.call(Method::GET, &url, None).await?;
        if response.0 == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        accepted(response).map(Some)
    }

    pub async fn create(&self, field: &str, value: Value) -> Result<Value> {
        let mut document = json!({
            "apiVersion": self.kind.version,
            "kind": self.kind.name,
            "metadata": {"name": self.name},
        });
        document[field] = value;
        let response = self.call(Method::POST, &self.collection, Some(&document));
        accepted(response.await?)
    }

    pub async fn update(&self, document: Value) -> Result<Value> {
        let url = format!("{}/{}", self.collection, self.name);
        accepted(self.call(Method::PUT, &url, Some(&document)).await?)
    }
}

#[async_trait]
impl LeaseApi for Object {
    async fn get(&self) -> Result<Option<Value>> {
        self.get().await
    }

    async fn create(&self, spec: Value) -> Result<Value> {
        self.create("spec", spec).await
    }

    async fn update(&self, lease: Value) -> Result<Value> {
        self.update(lease).await
    }
}

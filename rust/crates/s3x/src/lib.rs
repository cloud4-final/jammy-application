mod error;
mod http;
mod tls;
mod upload;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use aws_config::environment::EnvironmentVariableRegionProvider;
use aws_config::meta::region::RegionProviderChain;
use aws_config::profile::{ProfileFileCredentialsProvider, ProfileFileRegionProvider};
use aws_config::provider_config::ProviderConfig;
use aws_config::timeout::TimeoutConfig;
use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::{
    Credentials, RequestChecksumCalculation, ResponseChecksumValidation,
    StalledStreamProtectionConfig,
};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use bytes::Bytes;
use jammy_common::config::{lookup, parse_bool};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::Semaphore;

use aws_smithy_runtime_api::client::http::SharedHttpClient;
pub use error::S3Error;
pub use http::client as http_client;
pub use upload::{Progress, RESPONSE_TIMEOUT, Source};

pub const PARQUET: &str = "application/vnd.apache.parquet";
pub const JSON: &str = "application/json";
const FIRST_PART: u64 = 64 << 20;
const MAX_PARTS: u64 = 10_000;
const ABORT_TIMEOUT: Duration = Duration::from_secs(10);

pub type Reader = Pin<Box<dyn AsyncRead + Send>>;

pub fn normalize_prefix(raw: &str) -> String {
    match raw.trim_matches('/') {
        "" => String::new(),
        trimmed => format!("{trimmed}/"),
    }
}

pub fn prefix() -> Result<String> {
    Ok(normalize_prefix(&lookup("S3_PREFIX", "")?))
}

fn ca_bundle() -> Result<Option<Vec<u8>>> {
    for name in ["AWS_CA_BUNDLE", "SSL_CERT_FILE"] {
        if let Some(path) = std::env::var_os(name).filter(|path| !path.is_empty()) {
            let bundle = std::fs::read(path).with_context(|| format!("read {name} failed"))?;
            return Ok(Some(bundle));
        }
    }
    Ok(None)
}

fn transport() -> Result<SharedHttpClient> {
    http::client(ca_bundle()?.as_deref())
}

pub async fn sdk(
    region: &str,
    credentials: Option<Credentials>,
    use_bundle: bool,
) -> Result<SdkConfig> {
    let transport = if use_bundle {
        transport()?
    } else {
        http::client(None)?
    };
    let mut loader = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(region.to_owned()))
        .http_client(transport);
    if let Some(credentials) = credentials {
        loader = loader.credentials_provider(credentials);
    }
    Ok(loader.load().await)
}

pub async fn ambient(fallback: &str) -> Result<SdkConfig> {
    let region = RegionProviderChain::first_try(EnvironmentVariableRegionProvider::new())
        .or_else(ProfileFileRegionProvider::new())
        .or_else(Region::new(fallback.to_owned()));
    Ok(aws_config::defaults(BehaviorVersion::latest())
        .region(region)
        .http_client(transport()?)
        .load()
        .await)
}

pub async fn profile(name: &str, region: &str) -> Result<SdkConfig> {
    let region = Region::new(region.to_owned());
    let transport = http::client(None)?;
    let provider = ProviderConfig::default()
        .with_region(Some(region.clone()))
        .with_http_client(transport.clone());
    let credentials = ProfileFileCredentialsProvider::builder()
        .configure(&provider)
        .profile_name(name)
        .build();
    Ok(aws_config::defaults(BehaviorVersion::latest())
        .region(region)
        .http_client(transport)
        .credentials_provider(credentials)
        .load()
        .await)
}

pub async fn single_attempt(timeout: Duration) -> Result<SdkConfig> {
    let bounded = TimeoutConfig::builder().operation_timeout(timeout).build();
    Ok(aws_config::defaults(BehaviorVersion::latest())
        .http_client(transport()?)
        .retry_config(RetryConfig::disabled())
        .timeout_config(bounded)
        .load()
        .await)
}

pub struct Endpoint {
    pub url: Option<String>,
    pub path_style: bool,
    pub retry: bool,
}

pub fn build(config: &SdkConfig, endpoint: Endpoint) -> Client {
    let mut builder = aws_sdk_s3::config::Builder::from(config)
        .force_path_style(endpoint.path_style)
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
        .stalled_stream_protection(
            StalledStreamProtectionConfig::enabled()
                .upload_enabled(false)
                .build(),
        );
    if let Some(url) = endpoint.url {
        builder = builder.endpoint_url(url);
    }
    if !endpoint.retry {
        builder = builder.retry_config(RetryConfig::disabled());
    }
    Client::from_conf(builder.build())
}

pub async fn connect(credentials: Option<Credentials>, retry: bool) -> Result<Client> {
    let region = lookup("S3_REGION", "ap-northeast-2")?;
    let endpoint = lookup("S3_ENDPOINT", "")?;
    if !endpoint.is_empty() {
        let valid = url::Url::parse(&endpoint).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some_and(|host| !host.is_empty())
        });
        if !valid {
            bail!("invalid S3_ENDPOINT");
        }
    }
    let path_style = parse_bool(&lookup("S3_FORCE_PATH_STYLE", "false")?)
        .map_err(|error| anyhow!("invalid S3_FORCE_PATH_STYLE: {error:#}"))?;
    let config = sdk(&region, credentials, true).await?;
    Ok(build(
        &config,
        Endpoint {
            url: (!endpoint.is_empty()).then_some(endpoint),
            path_style,
            retry,
        },
    ))
}

pub async fn bounded<T, E>(
    operation: &str,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, S3Error>
where
    S3Error: From<E>,
{
    match tokio::time::timeout(RESPONSE_TIMEOUT, call).await {
        Ok(result) => Ok(result?),
        Err(_) => Err(S3Error::timeout(operation)),
    }
}

async fn watched<T, E>(
    operation: &str,
    progress: &Progress,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, S3Error>
where
    S3Error: From<E>,
{
    tokio::select! {
        result = call => Ok(result?),
        () = progress.stalled() => Err(S3Error::timeout(operation)),
    }
}

#[async_trait]
pub trait Objects: Send + Sync {
    async fn put(&self, key: &str, source: Source, size: u64, media: &str) -> Result<()>;
    async fn get(&self, key: &str) -> Result<Reader>;
    async fn exists(&self, key: &str) -> Result<bool>;
    async fn list(&self, prefix: &str) -> Result<Vec<String>>;
    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<bool>;
}

pub async fn read_all(store: &dyn Objects, key: &str) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    store.get(key).await?.read_to_end(&mut data).await?;
    Ok(data)
}

#[derive(Clone)]
pub struct Bucket {
    pub client: Client,
    pub name: String,
    limit: u64,
    slot: Option<Arc<Semaphore>>,
}

pub fn part_size(size: u64) -> u64 {
    FIRST_PART.max(size.div_ceil(MAX_PARTS))
}

impl Bucket {
    pub fn new(client: Client, name: &str, limit: u64) -> Self {
        Self {
            client,
            name: name.to_owned(),
            limit,
            slot: (limit > 0).then(|| Arc::new(Semaphore::new(1))),
        }
    }

    async fn single(&self, key: &str, source: &Source, size: u64, media: &str) -> Result<()> {
        let progress = Progress::new();
        let body = upload::body(source, 0, size, self.limit, progress.clone()).await?;
        let call = self
            .client
            .put_object()
            .bucket(&self.name)
            .key(key)
            .content_type(media)
            .content_length(size as i64)
            .body(body)
            .customize()
            .disable_payload_signing()
            .send();
        watched("PutObject", &progress, call).await?;
        Ok(())
    }

    async fn parts(
        &self,
        key: &str,
        upload: &str,
        source: &Source,
        size: u64,
    ) -> Result<Vec<CompletedPart>> {
        let step = part_size(size);
        let mut completed = Vec::new();
        for (index, offset) in (0..size).step_by(step as usize).enumerate() {
            let length = step.min(size - offset);
            let number = index as i32 + 1;
            let progress = Progress::new();
            let body = upload::body(source, offset, length, self.limit, progress.clone()).await?;
            let call = self
                .client
                .upload_part()
                .bucket(&self.name)
                .key(key)
                .upload_id(upload)
                .part_number(number)
                .content_length(length as i64)
                .body(body)
                .customize()
                .disable_payload_signing()
                .send();
            let part = watched("UploadPart", &progress, call).await?;
            completed.push(
                CompletedPart::builder()
                    .part_number(number)
                    .set_e_tag(part.e_tag)
                    .build(),
            );
        }
        Ok(completed)
    }

    async fn multipart(&self, key: &str, source: &Source, size: u64, media: &str) -> Result<()> {
        let created = bounded(
            "CreateMultipartUpload",
            self.client
                .create_multipart_upload()
                .bucket(&self.name)
                .key(key)
                .content_type(media)
                .send(),
        )
        .await?;
        let upload = created.upload_id().unwrap_or_default();
        let finish = async {
            let parts = self.parts(key, upload, source, size).await?;
            let completed = CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build();
            bounded(
                "CompleteMultipartUpload",
                self.client
                    .complete_multipart_upload()
                    .bucket(&self.name)
                    .key(key)
                    .upload_id(upload)
                    .multipart_upload(completed)
                    .send(),
            )
            .await?;
            Ok(())
        };
        let result = finish.await;
        if result.is_err() {
            let abort = self
                .client
                .abort_multipart_upload()
                .bucket(&self.name)
                .key(key)
                .upload_id(upload)
                .send();
            let _ = tokio::time::timeout(ABORT_TIMEOUT, abort).await;
        }
        result
    }
}

#[async_trait]
impl Objects for Bucket {
    async fn put(&self, key: &str, source: Source, size: u64, media: &str) -> Result<()> {
        let _slot = match &self.slot {
            Some(slot) => Some(slot.acquire().await?),
            None => None,
        };
        if size > FIRST_PART {
            self.multipart(key, &source, size, media).await
        } else {
            self.single(key, &source, size, media).await
        }
    }

    async fn get(&self, key: &str) -> Result<Reader> {
        let call = self.client.get_object().bucket(&self.name).key(key).send();
        let output = bounded("GetObject", call).await?;
        Ok(Box::pin(output.body.into_async_read()))
    }

    async fn exists(&self, key: &str) -> Result<bool> {
        let call = self
            .client
            .list_objects_v2()
            .bucket(&self.name)
            .prefix(key)
            .max_keys(1)
            .send();
        let output = bounded("ListObjectsV2", call).await?;
        Ok(output.contents().first().and_then(|object| object.key()) == Some(key))
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        let mut token = None;
        loop {
            let call = self
                .client
                .list_objects_v2()
                .bucket(&self.name)
                .prefix(prefix)
                .set_continuation_token(token)
                .send();
            let page = bounded("ListObjectsV2", call).await?;
            keys.extend(
                page.contents()
                    .iter()
                    .filter_map(|object| object.key.clone()),
            );
            token = page.next_continuation_token;
            if page.is_truncated != Some(true) || token.is_none() {
                return Ok(keys);
            }
        }
    }

    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<bool> {
        let call = self
            .client
            .put_object()
            .bucket(&self.name)
            .key(key)
            .content_type(JSON)
            .if_none_match("*")
            .body(ByteStream::from(data))
            .customize()
            .disable_payload_signing()
            .send();
        match bounded("PutObject", call).await {
            Ok(_) => Ok(true),
            Err(error) if error.status == Some(412) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
}

pub async fn body(source: &Source, size: u64, progress: Progress) -> std::io::Result<ByteStream> {
    upload::body(source, 0, size, 0, progress).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_prefixes() {
        for (raw, want) in [
            ("", ""),
            ("/", ""),
            ("///", ""),
            ("site-a", "site-a/"),
            ("/site-a/prod/", "site-a/prod/"),
        ] {
            assert_eq!(normalize_prefix(raw), want);
        }
    }

    #[test]
    fn scales_parts_above_ten_thousand() {
        assert_eq!(part_size(1), FIRST_PART);
        assert_eq!(part_size(FIRST_PART * MAX_PARTS), FIRST_PART);
        let size = FIRST_PART * MAX_PARTS + 1;
        assert!(size.div_ceil(part_size(size)) <= MAX_PARTS);
    }

    #[tokio::test]
    async fn limits_upload_rate() {
        let data = Source::Bytes(Bytes::from(vec![1; 300 << 10]));
        let started = std::time::Instant::now();
        let body = upload::body(&data, 0, 300 << 10, 1 << 20, Progress::new())
            .await
            .unwrap();
        assert_eq!(body.collect().await.unwrap().into_bytes().len(), 300 << 10);
        assert!(started.elapsed() >= Duration::from_millis(280));
    }
}

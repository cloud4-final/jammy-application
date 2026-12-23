mod support;

use aws_sdk_s3::config::Credentials;
use jammy_s3::{Endpoint, S3Error, build, http_client, sdk};
use support::{Server, serve};

async fn head(server: &Server, bundle: &str) -> Result<(), S3Error> {
    let credentials = Credentials::new("test", "test", None, None, "test");
    let config = sdk("garage", Some(credentials), false)
        .await
        .unwrap()
        .into_builder()
        .http_client(http_client(Some(bundle.as_bytes())).unwrap())
        .build();
    let client = build(
        &config,
        Endpoint {
            url: Some(server.url.clone()),
            path_style: true,
            retry: false,
        },
    );
    client
        .head_bucket()
        .bucket("jammy")
        .send()
        .await
        .map(drop)
        .map_err(S3Error::from)
}

#[tokio::test]
async fn accepts_only_the_pinned_ca_certificate() {
    let pinned = serve(&["127.0.0.1"], false).await;
    head(&pinned, &pinned.pem).await.unwrap();

    let other = serve(&["127.0.0.1"], false).await;
    let rejected = head(&other, &pinned.pem).await.unwrap_err();
    assert!(rejected.io, "{rejected}");

    let renamed = serve(&["garage.example"], false).await;
    head(&renamed, &renamed.pem).await.unwrap_err();

    let expired = serve(&["127.0.0.1"], true).await;
    head(&expired, &expired.pem).await.unwrap_err();
}

#[test]
fn rejects_an_invalid_bundle() {
    assert!(http_client(Some(b"not a certificate")).is_err());
    assert!(http_client(None).is_ok());
}

mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_sdk_s3::config::Credentials;
use axum::Router;
use axum::extract::Request;
use axum::http::header;
use bytes::Bytes;
use jammy_s3::{Bucket, JSON, Objects, Source, connect};
use support::serve;
use tokio::net::TcpListener;

fn set(name: &str, value: &str) {
    unsafe { std::env::set_var(name, value) }
}

async fn bucket() -> Bucket {
    let credentials = Credentials::new("test", "secret", None, None, "test");
    let client = connect(Some(credentials), false).await.unwrap();
    Bucket::new(client, "jammy", 0)
}

fn small() -> Source {
    Source::Bytes(Bytes::from_static(b"{}"))
}

async fn signs_path_style_requests() {
    let seen: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
    let record = seen.clone();
    let router = Router::new().fallback(move |request: Request| async move {
        let path = format!("{} {}", request.method(), request.uri().path());
        let signature = request.headers().get(header::AUTHORIZATION).unwrap();
        let signature = signature.to_str().unwrap().to_owned();
        record.lock().unwrap().push((path, signature));
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    set(
        "S3_ENDPOINT",
        &format!("http://{}", listener.local_addr().unwrap()),
    );
    tokio::spawn(async move { axum::serve(listener, router).await });
    let bucket = bucket().await;
    bucket.put("a/b.json", small(), 2, JSON).await.unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, "PUT /jammy/a/b.json");
    assert!(
        seen[0].1.contains("/garage/s3/aws4_request"),
        "{}",
        seen[0].1
    );
}

async fn trusts_the_configured_bundle() {
    let server = serve(&["127.0.0.1"], false).await;
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &server.pem).unwrap();
    set("S3_ENDPOINT", &server.url);
    let unknown = bucket().await.put("a", small(), 2, JSON).await;
    assert!(unknown.is_err());
    set("SSL_CERT_FILE", file.path().to_str().unwrap());
    bucket().await.put("a", small(), 2, JSON).await.unwrap();
    set("AWS_CA_BUNDLE", "/missing.pem");
    let credentials = Credentials::new("test", "secret", None, None, "test");
    let error = connect(Some(credentials), false).await.unwrap_err();
    assert!(error.to_string().contains("AWS_CA_BUNDLE"), "{error:#}");
    unsafe {
        std::env::remove_var("AWS_CA_BUNDLE");
        std::env::remove_var("SSL_CERT_FILE");
    }
}

async fn gives_up_on_a_silent_server() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    set(
        "S3_ENDPOINT",
        &format!("http://{}", listener.local_addr().unwrap()),
    );
    let silent = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let bucket = bucket().await;
    let put = tokio::spawn(async move { bucket.put("a", small(), 2, JSON).await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
    let result = tokio::time::timeout(Duration::from_secs(5), put).await;
    let error = result.expect("put stalled").unwrap().unwrap_err();
    assert!(format!("{error:#}").contains("PutObject"), "{error:#}");
    silent.abort();
}

#[tokio::test]
async fn connects_with_environment_settings() {
    set("S3_REGION", "garage");
    set("S3_FORCE_PATH_STYLE", "true");
    signs_path_style_requests().await;
    trusts_the_configured_bundle().await;
    gives_up_on_a_silent_server().await;
    for (name, value) in [
        ("S3_ENDPOINT", "garage:3900"),
        ("S3_ENDPOINT", "ftp://a"),
        ("S3_FORCE_PATH_STYLE", "maybe"),
    ] {
        let previous = std::env::var(name).unwrap();
        set(name, value);
        let error = connect(None, false).await.unwrap_err().to_string();
        assert!(error.starts_with(&format!("invalid {name}")), "{error}");
        set(name, &previous);
    }
}

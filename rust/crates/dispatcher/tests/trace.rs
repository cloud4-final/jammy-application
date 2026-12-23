mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use opentelemetry::trace::{SpanKind, Status, TracerProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use support::*;
use testkit::Database;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::layer::SubscriberExt;

#[tokio::test]
async fn traces_every_command() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
    let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));

    let database = Database::migrated().await;
    reset(&database).await;
    many_assets(&database, 2).await;
    instruct(&database, "i-1", "20.000", "{}").await;
    let leader = leading(&database).await;
    let failed = Arc::new(AtomicBool::new(false));
    let gateway = Gateway::new(move |_, _| {
        let first = !failed.swap(true, Ordering::SeqCst);
        (if first { 503 } else { 200 }, Duration::ZERO)
    })
    .await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let stop = CancellationToken::new();
    let rig = rig(&leader, None, options(&gateway.url));
    assert!(
        rig.dispatcher
            .dispatch_next(deadline, &stop, &[])
            .await
            .unwrap()
            .is_some()
    );

    let spans = exporter.get_finished_spans().unwrap();
    let spans: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "POST /v1/commands")
        .collect();
    assert_eq!(spans.len(), 2);
    let mut codes = Vec::new();
    for span in spans {
        assert_eq!(span.span_kind, SpanKind::Client);
        let attribute = |name: &str| {
            let found = span
                .attributes
                .iter()
                .find(|pair| pair.key.as_str() == name);
            found.map(|pair| pair.value.to_string()).unwrap()
        };
        assert_eq!(attribute("http.request.method"), "POST");
        assert_eq!(
            attribute("url.full"),
            format!("{}/v1/commands", gateway.url)
        );
        let code = attribute("http.response.status_code");
        assert_eq!(matches!(span.status, Status::Error { .. }), code == "503");
        codes.push(code);
        let context = &span.span_context;
        let parent = format!("00-{}-{}-01", context.trace_id(), context.span_id());
        let headers = gateway.headers.lock().unwrap();
        assert!(headers.iter().any(|header| header["traceparent"] == parent));
    }
    codes.sort();
    assert_eq!(codes, ["200", "503"]);
}

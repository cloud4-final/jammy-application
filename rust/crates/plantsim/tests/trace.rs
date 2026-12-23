use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use http::Request;
use jammy_common::obs::Metrics;
use opentelemetry::trace::{SpanKind, Status, TracerProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use plantsim::simulator::Simulator;
use tower::ServiceExt;
use tracing_subscriber::layer::SubscriberExt;

#[tokio::test]
async fn continues_the_dispatcher_trace() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
    let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
    let metrics = Metrics::new("plantsim", "plantsim-1", "site-a").unwrap();
    let simulator = Simulator::new(Duration::ZERO, 1.0, &metrics).unwrap();
    let body = r#"{"command_id":"c","instruction_id":"i","asset_id":"a","reduction_kw":"1",
        "generation":1,"epoch":5,"valid_until":"2026-11-23T03:00:00Z"}"#;
    let parent = "00-00000000000000000000000000000042-0000000000000023-01";
    let request = Request::post("/v1/commands").header("traceparent", parent);
    let request = request.body(Body::from(body)).unwrap();
    let router = Arc::new(simulator).router();
    assert_eq!(router.oneshot(request).await.unwrap().status(), 503);
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    let span = &spans[0];
    assert_eq!(span.name, "POST /v1/commands");
    assert_eq!(span.span_kind, SpanKind::Server);
    assert_eq!(span.parent_span_id.to_string(), "0000000000000023");
    let trace = span.span_context.trace_id().to_string();
    assert_eq!(trace, "00000000000000000000000000000042");
    assert!(matches!(span.status, Status::Error { .. }));
    let attribute = |name: &str| {
        let found = span
            .attributes
            .iter()
            .find(|pair| pair.key.as_str() == name);
        found.unwrap().value.to_string()
    };
    assert_eq!(attribute("http.request.method"), "POST");
    assert_eq!(attribute("http.route"), "/v1/commands");
    assert_eq!(attribute("http.response.status_code"), "503");
}

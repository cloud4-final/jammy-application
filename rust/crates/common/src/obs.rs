use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, bail};
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::TracerProvider;
use opentelemetry::{Context, KeyValue};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::tonic_types::transport::ClientTlsConfig;
use opentelemetry_otlp::{LogExporter, SpanExporter, WithExportConfig, WithTonicConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use prometheus::{
    Encoder, Gauge, GaugeVec, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec,
    Opts, Registry, TextEncoder,
};
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;

use crate::config::{Common, lookup};
use crate::logx::{JsonLayer, parse_level};

pub const DURATION_BUCKETS: [f64; 13] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

static NATS_EVENTS: OnceLock<IntCounterVec> = OnceLock::new();

#[derive(Clone)]
pub struct Metrics {
    registry: Registry,
}

impl Metrics {
    pub fn new(service: &str, instance: &str, site: &str) -> Result<Self> {
        let labels = HashMap::from([
            ("service".to_owned(), service.to_owned()),
            ("instance".to_owned(), instance.to_owned()),
            ("site".to_owned(), site.to_owned()),
        ]);
        let registry = Registry::new_custom(None, Some(labels))?;
        #[cfg(target_os = "linux")]
        registry.register(Box::new(
            prometheus::process_collector::ProcessCollector::for_self(),
        ))?;
        Ok(Self { registry })
    }

    fn register<C: prometheus::core::Collector + Clone + 'static>(
        &self,
        collector: C,
    ) -> Result<C> {
        self.registry.register(Box::new(collector.clone()))?;
        Ok(collector)
    }

    pub fn counter(&self, name: &str, help: &str, labels: &[&str]) -> Result<IntCounterVec> {
        self.register(IntCounterVec::new(Opts::new(name, help), labels)?)
    }

    pub fn gauge(&self, name: &str, help: &str) -> Result<IntGauge> {
        self.register(IntGauge::new(name, help)?)
    }

    pub fn float_gauge(&self, name: &str, help: &str) -> Result<Gauge> {
        self.register(Gauge::new(name, help)?)
    }

    pub fn float_gauge_vec(&self, name: &str, help: &str, labels: &[&str]) -> Result<GaugeVec> {
        self.register(GaugeVec::new(Opts::new(name, help), labels)?)
    }

    pub fn gauge_vec(&self, name: &str, help: &str, labels: &[&str]) -> Result<IntGaugeVec> {
        self.register(IntGaugeVec::new(Opts::new(name, help), labels)?)
    }

    pub fn duration(&self, name: &str, help: &str, labels: &[&str]) -> Result<HistogramVec> {
        self.histogram(name, help, &DURATION_BUCKETS, labels)
    }

    pub fn histogram(
        &self,
        name: &str,
        help: &str,
        buckets: &[f64],
        labels: &[&str],
    ) -> Result<HistogramVec> {
        let options = HistogramOpts::new(name, help).buckets(buckets.to_vec());
        self.register(HistogramVec::new(options, labels)?)
    }

    pub fn http_duration(&self) -> Result<HistogramVec> {
        self.duration(
            "http_server_request_duration_seconds",
            "Duration of HTTP server requests.",
            &[
                "http_request_method",
                "http_route",
                "http_response_status_code",
            ],
        )
    }

    pub fn nats_events(&self) -> Result<IntCounterVec> {
        let events = self.counter(
            "jammy_nats_connection_events_total",
            "NATS client connection events by kind.",
            &["kind"],
        )?;
        for kind in ["disconnect", "reconnect", "closed", "error"] {
            events.with_label_values(&[kind]);
        }
        let _ = NATS_EVENTS.set(events.clone());
        Ok(events)
    }

    pub fn render(&self) -> Result<String> {
        let mut output = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut output)?;
        Ok(String::from_utf8(output)?)
    }
}

pub(crate) fn count_nats_event(kind: &str) {
    if let Some(events) = NATS_EVENTS.get() {
        events.with_label_values(&[kind]).inc();
    }
}

pub struct Telemetry {
    pub metrics: Metrics,
    traces: SdkTracerProvider,
    logs: Option<SdkLoggerProvider>,
}

impl Telemetry {
    pub fn setup(service: &'static str, common: &Common) -> Result<Self> {
        let resource = Resource::builder()
            .with_service_name(service)
            .with_attributes([
                KeyValue::new("service.instance.id", common.instance_id.clone()),
                KeyValue::new("service", service),
                KeyValue::new("instance", common.instance_id.clone()),
                KeyValue::new("site", common.site_id.clone()),
            ])
            .build();
        let endpoint = lookup("OTEL_EXPORTER_OTLP_ENDPOINT", "")?;
        let logs_off = lookup("OTEL_LOGS_EXPORTER", "")?.trim() == "none";
        let mut traces = SdkTracerProvider::builder().with_resource(resource.clone());
        let mut logs = None;
        if !endpoint.is_empty() {
            let parsed = url::Url::parse(&endpoint)
                .map_err(|_| anyhow!("invalid OTEL_EXPORTER_OTLP_ENDPOINT"))?;
            if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
                bail!("invalid OTEL_EXPORTER_OTLP_ENDPOINT");
            }
            let tls = ClientTlsConfig::new().with_native_roots();
            let exporter = SpanExporter::builder()
                .with_tonic()
                .with_endpoint(&endpoint);
            let exporter = if parsed.scheme() == "https" {
                exporter.with_tls_config(tls.clone()).build()?
            } else {
                exporter.build()?
            };
            traces = traces.with_batch_exporter(exporter);
            if !logs_off {
                let exporter = LogExporter::builder().with_tonic().with_endpoint(&endpoint);
                let exporter = if parsed.scheme() == "https" {
                    exporter.with_tls_config(tls).build()?
                } else {
                    exporter.build()?
                };
                logs = Some(
                    SdkLoggerProvider::builder()
                        .with_resource(resource)
                        .with_batch_exporter(exporter)
                        .build(),
                );
            }
        }
        let traces = traces.build();
        let level = LevelFilter::from_level(parse_level(&common.log_level)?);
        let own = Targets::new()
            .with_default(LevelFilter::OFF)
            .with_target("jammy", level)
            .with_target(service.replace('-', "_"), level);
        let spans = Targets::new()
            .with_default(LevelFilter::OFF)
            .with_target("jammy", LevelFilter::TRACE)
            .with_target(service.replace('-', "_"), LevelFilter::TRACE);
        tracing_subscriber::registry()
            .with(
                tracing_opentelemetry::layer()
                    .with_tracer(traces.tracer(service))
                    .with_location(false)
                    .with_threads(false)
                    .with_tracked_inactivity(false)
                    .with_filter(spans.with_target("jammy", LevelFilter::TRACE)),
            )
            .with(
                JsonLayer::new(
                    std::io::stdout,
                    service,
                    &common.instance_id,
                    &common.site_id,
                )
                .with_filter(own.clone()),
            )
            .with(
                logs.as_ref()
                    .map(OpenTelemetryTracingBridge::new)
                    .with_filter(own),
            )
            .try_init()
            .context("install telemetry")?;
        Ok(Self {
            metrics: Metrics::new(service, &common.instance_id, &common.site_id)?,
            traces,
            logs,
        })
    }

    pub async fn shutdown(self, timeout: Duration) {
        let flush = tokio::task::spawn_blocking(move || {
            let _ = self.traces.shutdown_with_timeout(timeout);
            if let Some(logs) = self.logs {
                let _ = logs.shutdown_with_timeout(timeout);
            }
        });
        let _ = tokio::time::timeout(timeout, flush).await;
    }
}

struct HttpHeaders<'a>(&'a http::HeaderMap);

impl Extractor for HttpHeaders<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }
    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(http::HeaderName::as_str).collect()
    }
}

pub fn extract_http(headers: &http::HeaderMap) -> Context {
    TraceContextPropagator::new().extract(&HttpHeaders(headers))
}

struct HttpInjector<'a>(&'a mut http::HeaderMap);

impl Injector for HttpInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        let name = http::HeaderName::try_from(key);
        if let (false, Ok(name), Ok(value)) = (value.is_empty(), name, value.parse()) {
            self.0.insert(name, value);
        }
    }
}

pub fn inject_http(context: &Context, headers: &mut http::HeaderMap) {
    TraceContextPropagator::new().inject_context(context, &mut HttpInjector(headers));
}

struct NatsInjector<'a>(&'a mut async_nats::HeaderMap);

impl Injector for NatsInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        let name = match key {
            "traceparent" => "Traceparent",
            "tracestate" => "Tracestate",
            other => other,
        };
        if !value.is_empty() {
            self.0.insert(name, value.as_str());
        }
    }
}

pub fn inject_nats(context: &Context, headers: &mut async_nats::HeaderMap) {
    TraceContextPropagator::new().inject_context(context, &mut NatsInjector(headers));
}

pub fn nats_header<'a>(headers: &'a async_nats::HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| AsRef::<str>::as_ref(key).eq_ignore_ascii_case(name))
        .and_then(|(_, values)| values.first())
        .map(async_nats::HeaderValue::as_str)
}

struct NatsHeaders<'a>(&'a async_nats::HeaderMap);

impl Extractor for NatsHeaders<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        nats_header(self.0, key)
    }
    fn keys(&self) -> Vec<&str> {
        self.0.iter().map(|(key, _)| key.as_ref()).collect()
    }
}

pub fn extract_nats(headers: &async_nats::HeaderMap) -> Context {
    TraceContextPropagator::new().extract(&NatsHeaders(headers))
}

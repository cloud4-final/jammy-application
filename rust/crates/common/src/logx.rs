use std::io::Write;
use std::sync::OnceLock;

use anyhow::{Result, bail};
use chrono::{SecondsFormat, Utc};
use opentelemetry::trace::TraceContextExt;
use serde_json::{Map, Value};
use tracing::field::{Field, Visit};
use tracing::{Dispatch, Event, Level, Subscriber, dispatcher::WeakDispatch};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

pub fn parse_level(value: &str) -> Result<Level> {
    Ok(match value.to_ascii_lowercase().as_str() {
        "debug" => Level::DEBUG,
        "info" => Level::INFO,
        "warn" => Level::WARN,
        "error" => Level::ERROR,
        _ => bail!("invalid LOG_LEVEL"),
    })
}

pub struct JsonLayer<W> {
    writer: W,
    service: String,
    instance: String,
    site: String,
    dispatch: OnceLock<WeakDispatch>,
}

impl<W> JsonLayer<W> {
    pub fn new(writer: W, service: &str, instance: &str, site: &str) -> Self {
        Self {
            writer,
            service: service.into(),
            instance: instance.into(),
            site: site.into(),
            dispatch: OnceLock::new(),
        }
    }
}

#[derive(Default)]
struct Fields {
    message: String,
    values: Map<String, Value>,
}

impl Fields {
    fn put(&mut self, field: &Field, value: Value) {
        if field.name() == "message" {
            self.message = value
                .as_str()
                .map_or_else(|| value.to_string(), str::to_owned);
        } else {
            self.values.insert(field.name().to_owned(), value);
        }
    }
}

impl Visit for Fields {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.put(field, value.into());
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.put(field, value.into());
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.put(field, value.into());
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.put(field, value.into());
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field, value.into());
    }
    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.put(field, value.to_string().into());
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.put(field, format!("{value:?}").into());
    }
}

impl<S, W> Layer<S> for JsonLayer<W>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: for<'a> tracing_subscriber::fmt::MakeWriter<'a> + 'static,
{
    fn on_register_dispatch(&self, subscriber: &Dispatch) {
        let _ = self.dispatch.set(subscriber.downgrade());
    }

    fn on_event(&self, event: &Event<'_>, context: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let (mut trace_id, mut span_id) = (String::new(), String::new());
        let span = context.event_span(event);
        if let (Some(span), Some(dispatch)) =
            (span, self.dispatch.get().and_then(WeakDispatch::upgrade))
            && let Some(otel) = tracing_opentelemetry::get_otel_context(&span.id(), &dispatch)
        {
            let active = otel.span().span_context().clone();
            if active.is_valid() {
                trace_id = active.trace_id().to_string();
                span_id = active.span_id().to_string();
            }
        }
        let mut row = Map::new();
        row.insert(
            "ts".into(),
            Utc::now()
                .to_rfc3339_opts(SecondsFormat::Nanos, true)
                .into(),
        );
        row.insert("level".into(), event.metadata().level().as_str().into());
        row.insert("msg".into(), fields.message.into());
        row.insert("service".into(), self.service.clone().into());
        row.insert("instance".into(), self.instance.clone().into());
        row.insert("site".into(), self.site.clone().into());
        row.insert("trace_id".into(), trace_id.into());
        row.insert("span_id".into(), span_id.into());
        row.extend(fields.values);
        let mut line = Value::Object(row).to_string();
        line.push('\n');
        let _ = self.writer.make_writer().write_all(line.as_bytes());
    }
}

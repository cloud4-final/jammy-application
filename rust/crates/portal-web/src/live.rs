use std::collections::HashMap;
use std::convert::Infallible;
use std::io::Read;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use askama::Template;
use async_trait::async_trait;
use axum::Extension;
use axum::body::Body;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use flate2::read::MultiGzDecoder;
use futures::stream;
use http::{HeaderMap, StatusCode, header};
use jammy_common::httpserver::Streaming;
use jammy_common::problem::go_json;
use jammy_common::timefmt::rfc3339;
use jammy_s3::S3Error;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::{Instant, Interval, MissedTickBehavior, Sleep, interval, interval_at, timeout};
use tokio_util::sync::CancellationToken;

use crate::portal::text;
use crate::sites::{self, Sites};
use crate::source::PublicStatus;
use crate::status::Status;
use crate::view::{Metering, MeteringPage};

const MAX_OBJECT: u64 = 16 << 20;
const READ_TIMEOUT: Duration = Duration::from_secs(2);
const STATUS_TICKS: u64 = 10;

#[async_trait]
pub trait Objects: Send + Sync {
    async fn fetch(&self, etag: &str) -> Result<Option<(Bytes, String)>>;
}

pub struct Object {
    pub client: aws_sdk_s3::Client,
    pub bucket: String,
    pub key: String,
}

#[async_trait]
impl Objects for Object {
    async fn fetch(&self, etag: &str) -> Result<Option<(Bytes, String)>> {
        let read = async {
            let call = self.client.get_object().bucket(&self.bucket).key(&self.key);
            let etag = (!etag.is_empty()).then(|| etag.to_owned());
            let object = match call.set_if_none_match(etag).send().await {
                Ok(object) => object,
                Err(error) => {
                    let error = S3Error::from(error);
                    return match error.status {
                        Some(304 | 404) => Ok(None),
                        _ => Err(error.into()),
                    };
                }
            };
            let mut data = Vec::new();
            let mut body = object.body.into_async_read().take(MAX_OBJECT + 1);
            body.read_to_end(&mut data).await?;
            if data.len() as u64 > MAX_OBJECT {
                bail!("live object too large");
            }
            Ok(Some((data.into(), object.e_tag.unwrap_or_default())))
        };
        timeout(READ_TIMEOUT, read)
            .await
            .context("live object read timed out")?
    }
}

#[derive(Default, PartialEq)]
struct Summary {
    layout: String,
    version: String,
    full: String,
    delta: String,
}

impl Summary {
    fn since(&self, layout: &str, version: &str) -> &str {
        if self.version == version {
            ""
        } else if self.layout == layout {
            &self.delta
        } else {
            &self.full
        }
    }
}

#[derive(Clone, Default, PartialEq)]
struct Snapshot {
    live: Arc<str>,
    status: Arc<str>,
    metering: Arc<Summary>,
}

#[derive(Clone, Default)]
struct Tenant {
    live: Arc<str>,
    source: String,
    metering: Arc<Summary>,
}

#[derive(Default)]
struct State {
    etag: String,
    epoch: i64,
    as_of: DateTime<Utc>,
    tenants: HashMap<String, Tenant>,
    status: Arc<str>,
}

impl State {
    fn snapshot(&self, tenant: &str) -> Snapshot {
        let tenant = self.tenants.get(tenant).cloned().unwrap_or_default();
        let live = if tenant.live.is_empty() && self.as_of != DateTime::<Utc>::default() {
            live_data(self.as_of, "[]").into()
        } else {
            tenant.live
        };
        Snapshot {
            live,
            status: self.status.clone(),
            metering: tenant.metering,
        }
    }
}

#[derive(Deserialize)]
struct Published<'a> {
    epoch: i64,
    as_of: DateTime<Utc>,
    #[serde(borrow, default)]
    tenants: HashMap<String, &'a RawValue>,
    #[serde(default)]
    minute: String,
    #[serde(borrow, default)]
    summaries: HashMap<String, &'a RawValue>,
}

#[derive(Clone, Copy)]
struct Number(f64);

impl Serialize for Number {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let rounded = (self.0 * 100.0).round() / 100.0;
        if rounded.fract() == 0.0 && rounded.abs() < 1e15 {
            serializer.serialize_i64(rounded as i64)
        } else {
            serializer.serialize_f64(rounded)
        }
    }
}

#[derive(Serialize)]
struct Event<'a> {
    minute: &'a str,
    total_kw: Number,
    layout: &'a str,
    version: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    html: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    v: Vec<Number>,
}

fn live_data(as_of: DateTime<Utc>, assets: &str) -> String {
    format!(r#"{{"as_of":"{}","assets":{assets}}}"#, rfc3339(&as_of))
}

fn hash(value: &[u8], size: usize) -> String {
    hex::encode(&Sha256::digest(value)[..size])
}

fn summarize(
    tenant: &str,
    minute: &str,
    source: &str,
    assets: &RawValue,
    sites: &Sites,
) -> Result<Summary> {
    let view = Metering {
        tenant_id: tenant.to_owned(),
        minute: minute.to_owned(),
        assets: serde_json::from_str(assets.get())?,
    };
    let page = MeteringPage {
        metering_state: None,
        map: sites::place(&view, sites),
        view: &view,
    };
    let ids: Vec<_> = view.assets.iter().map(|a| a.asset_id.as_str()).collect();
    let (layout, version) = (
        if view.mixed() {
            hash(source.as_bytes(), 6)
        } else {
            hash(ids.join("\n").as_bytes(), 6)
        },
        hash(source.as_bytes(), 6),
    );
    let event = |html, v| {
        go_json(&Event {
            minute,
            total_kw: Number(view.total_kw()),
            layout: &layout,
            version: &version,
            html,
            v,
        })
    };
    let values = view
        .assets
        .iter()
        .flat_map(|a| [a.avg_kw, a.min_kw, a.max_kw, a.count as f64].map(Number));
    Ok(Summary {
        full: event(Some(page.render()?), Vec::new()),
        delta: event(None, values.collect()),
        layout,
        version,
    })
}

pub struct Hub {
    objects: Box<dyn Objects>,
    status: Option<Arc<dyn PublicStatus>>,
    sites: Sites,
    state: watch::Sender<State>,
    streams: Arc<Semaphore>,
    stop: CancellationToken,
    pub resend: Duration,
    pub lifetime: Duration,
}

impl Hub {
    pub fn new(
        objects: Box<dyn Objects>,
        status: Option<Arc<dyn PublicStatus>>,
        sites: Sites,
        streams: usize,
        stop: CancellationToken,
    ) -> Self {
        Self {
            objects,
            status,
            sites,
            state: watch::Sender::default(),
            streams: Arc::new(Semaphore::new(streams)),
            stop,
            resend: Duration::from_secs(5),
            lifetime: Duration::from_secs(15 * 60),
        }
    }

    pub async fn run(&self) {
        let mut ticks = interval(Duration::from_secs(1));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut failing = false;
        for tick in (0..STATUS_TICKS).cycle() {
            ticks.tick().await;
            if tick == 0 {
                self.refresh_status().await;
            }
            let result = self.refresh().await;
            if let (Err(error), false) = (&result, failing) {
                tracing::warn!(error = format!("{error:#}"), "portal live read failed");
            }
            failing = result.is_err();
        }
    }

    pub async fn refresh(&self) -> Result<()> {
        let etag = self.state.borrow().etag.clone();
        let Some((body, etag)) = self.objects.fetch(&etag).await? else {
            return Ok(());
        };
        let mut data = Vec::new();
        MultiGzDecoder::new(&body[..])
            .take(MAX_OBJECT)
            .read_to_end(&mut data)?;
        let object: Published<'_> = serde_json::from_slice(&data)?;
        let mut tenants = {
            let state = self.state.borrow();
            if (object.epoch, object.as_of) <= (state.epoch, state.as_of) {
                return Ok(());
            }
            state.tenants.clone()
        };
        for tenant in tenants.values_mut() {
            tenant.live = Arc::default();
        }
        for (tenant, assets) in object.tenants {
            tenants.entry(tenant).or_default().live = live_data(object.as_of, assets.get()).into();
        }
        for (tenant, assets) in object.summaries {
            let source = object.minute.clone() + assets.get();
            let entry = tenants.entry(tenant.clone()).or_default();
            if entry.source != source {
                let summary = summarize(&tenant, &object.minute, &source, assets, &self.sites)?;
                entry.metering = Arc::new(summary);
                entry.source = source;
            }
        }
        self.state.send_modify(|state| {
            state.etag = etag;
            state.epoch = object.epoch;
            state.as_of = object.as_of;
            state.tenants = tenants;
        });
        Ok(())
    }

    pub async fn refresh_status(&self) {
        let Some(status) = &self.status else {
            return;
        };
        let raw = timeout(READ_TIMEOUT, status.fetch()).await;
        let status = raw
            .context("public status timed out")
            .flatten()
            .and_then(|raw| Status::parse(&raw, Utc::now()));
        let data = status.map_or_else(|_| "null".to_owned(), |status| go_json(&status));
        self.state.send_if_modified(|state| {
            let changed = *state.status != *data;
            if changed {
                state.status = data.into();
            }
            changed
        });
    }

    pub fn events(&self, tenant: &str, layout: String) -> Response {
        let Ok(permit) = self.streams.clone().try_acquire_owned() else {
            let message = "접속이 많아 잠시 후 다시 시도합니다.";
            let busy = text(StatusCode::SERVICE_UNAVAILABLE, message);
            return ([(header::RETRY_AFTER, "30")], busy).into_response();
        };
        let lifetime = self.lifetime.mul_f64(1.0 - rand::random_range(0.0..=0.1));
        let mut resend = interval_at(Instant::now() + self.resend, self.resend);
        resend.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let events = Events {
            state: self.state.subscribe(),
            stop: self.stop.clone(),
            tenant: tenant.to_owned(),
            layout,
            sent: Snapshot::default(),
            started: false,
            due: false,
            resend,
            lifetime: Box::pin(tokio::time::sleep(lifetime)),
            _permit: permit,
        };
        let body = stream::unfold(events, |mut events| async {
            let chunk = events.next().await?;
            Some((Ok::<_, Infallible>(chunk), events))
        });
        let headers = [
            ("content-type", "text/event-stream"),
            ("x-accel-buffering", "no"),
        ];
        (Extension(Streaming), headers, Body::from_stream(body)).into_response()
    }

    pub fn now(&self, tenant: &str, layout: &str, have: &str, headers: &HeaderMap) -> Response {
        let current = self.state.borrow().snapshot(tenant);
        if current == Snapshot::default() {
            let message = "현재값이 아직 없습니다.";
            return text(StatusCode::SERVICE_UNAVAILABLE, message);
        }
        let parts = [
            ("live", &*current.live),
            ("metering", current.metering.since(layout, have)),
            ("status", &*current.status),
        ];
        let parts: Vec<_> = parts
            .iter()
            .filter(|(_, data)| !data.is_empty())
            .map(|(name, data)| format!("\"{name}\":{data}"))
            .collect();
        let body = format!("{{{}}}", parts.join(","));
        let etag = format!("\"{}\"", hash(body.as_bytes(), 12));
        let held = headers.get(header::IF_NONE_MATCH);
        if held.is_some_and(|held| held.as_bytes() == etag.as_bytes()) {
            return (StatusCode::NOT_MODIFIED, [(header::ETAG, etag)]).into_response();
        }
        let headers = [
            (header::ETAG, etag),
            (header::CONTENT_TYPE, "application/json".to_owned()),
        ];
        (headers, body).into_response()
    }
}

struct Events {
    state: watch::Receiver<State>,
    stop: CancellationToken,
    tenant: String,
    layout: String,
    sent: Snapshot,
    started: bool,
    due: bool,
    resend: Interval,
    lifetime: Pin<Box<Sleep>>,
    _permit: OwnedSemaphorePermit,
}

impl Events {
    fn changes(&mut self) -> String {
        let current = self.state.borrow_and_update().snapshot(&self.tenant);
        let mut out = String::new();
        if !current.live.is_empty() && (self.due || current.live != self.sent.live) {
            out += &format!("event: live\ndata: {}\n\n", current.live);
            self.resend.reset();
        } else if self.due {
            out += "event: ping\ndata: null\n\n";
        }
        let summary = &current.metering;
        let data = summary.since(&self.layout, &self.sent.metering.version);
        if !data.is_empty() {
            out += &format!("id: {}\nevent: metering\ndata: {data}\n\n", summary.layout);
            self.layout.clone_from(&summary.layout);
        }
        if current.status != self.sent.status {
            out += &format!("event: status\ndata: {}\n\n", current.status);
        }
        self.sent = current;
        self.due = false;
        out
    }

    async fn next(&mut self) -> Option<Bytes> {
        if !self.started {
            self.started = true;
            let retry = rand::random_range(1000..10_000);
            return Some(format!("retry: {retry}\n\n").into());
        }
        loop {
            let out = self.changes();
            if !out.is_empty() {
                return Some(out.into());
            }
            tokio::select! {
                changed = self.state.changed() => changed.ok()?,
                _ = self.resend.tick() => self.due = true,
                () = &mut self.lifetime => return None,
                () = self.stop.cancelled() => return None,
            }
        }
    }
}

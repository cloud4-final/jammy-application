use anyhow::Result;
use jammy_common::obs::Metrics;
use prometheus::{Histogram, IntCounter, IntCounterVec, IntGauge};

#[derive(Clone)]
pub struct Instruments {
    pub files: IntCounterVec,
    pub upload_bytes: IntCounter,
    pub raw_bytes: IntCounter,
    pub upload_duration: Histogram,
    pub unacked: IntGauge,
    pub seal_conflicts: IntCounterVec,
    pub seals: IntCounterVec,
    pub messages: IntCounterVec,
    pub rows: IntCounterVec,
    pub lock_timeouts: IntCounter,
}

impl Instruments {
    pub fn new(metrics: &Metrics, streams: &[String]) -> Result<Self> {
        let single = |name: &str, help: &str| -> Result<IntCounter> {
            Ok(metrics
                .counter(name, help, &[])?
                .with_label_values::<&str>(&[]))
        };
        let instruments = Self {
            files: metrics.counter(
                "jammy_archiver_files_total",
                "Archive files and messages by result.",
                &["result", "reason"],
            )?,
            upload_bytes: single(
                "jammy_archiver_upload_bytes_total",
                "Uploaded Parquet bytes.",
            )?,
            raw_bytes: single(
                "jammy_archiver_raw_bytes_total",
                "Row bytes before encoding.",
            )?,
            upload_duration: metrics
                .duration(
                    "jammy_archiver_upload_duration_seconds",
                    "Primary upload duration.",
                    &[],
                )?
                .with_label_values::<&str>(&[]),
            unacked: metrics.gauge(
                "jammy_archiver_unacked_messages",
                "Messages held before archive commit.",
            )?,
            seal_conflicts: metrics.counter(
                "jammy_archiver_seal_conflicts_total",
                "Seals that differ from the stored seal.",
                &["ingest"],
            )?,
            seals: metrics.counter(
                "jammy_archiver_seals_total",
                "Hour seals by result.",
                &["result"],
            )?,
            messages: metrics.counter(
                "jammy_archiver_messages_total",
                "Archived messages by stream.",
                &["stream_name"],
            )?,
            rows: metrics.counter(
                "jammy_archiver_rows_total",
                "Archived rows by stream.",
                &["stream_name"],
            )?,
            lock_timeouts: single(
                "jammy_archiver_detach_lock_timeouts_total",
                "Partition detach lock timeouts.",
            )?,
        };
        for result in ["ok", "conflict", "error"] {
            instruments.seals.with_label_values(&[result]);
        }
        for stream in streams {
            instruments.messages.with_label_values(&[stream]);
            instruments.rows.with_label_values(&[stream]);
        }
        Ok(instruments)
    }

    pub fn file(&self, result: &str) {
        self.files.with_label_values(&[result, ""]).inc();
    }

    pub fn retry(&self, reason: &str) {
        self.files.with_label_values(&["retry", reason]).inc();
    }

    pub fn seal(&self, result: &str) {
        self.seals.with_label_values(&[result]).inc();
    }
}

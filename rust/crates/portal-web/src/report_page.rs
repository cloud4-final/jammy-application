use askama::Template;
use chrono::{DateTime, FixedOffset, Utc};
use serde::Deserialize;

use crate::portal::Viewer;

#[derive(Default, Deserialize)]
#[serde(default)]
pub(crate) struct SettlementReport {
    pub schema_version: u16,
    month: String,
    sample_only: Option<bool>,
    coverage: Coverage,
    source: Source,
    settlements: Vec<Settlement>,
}

impl SettlementReport {
    fn label(&self) -> &'static str {
        match self.sample_only {
            None => "정산 구분 미확인",
            Some(true) => "시험용 샘플",
            Some(false) if self.coverage.complete_month => "월간 정산",
            Some(false) => "부분 집계",
        }
    }

    pub(crate) fn csv(&self) -> String {
        let mut csv = String::from(
            "\u{feff}설비,지시 시작(KST),지시 종료(KST),요청 감축량(kW),관측 감축량(kW),이행 판정,정산 구분\r\n",
        );
        for row in &self.settlements {
            let fields = [
                csv_asset(&row.asset_id),
                kst(&row.valid_from),
                kst(&row.valid_until),
                kw(&row.requested_reduction_kw),
                kw(&row.observed_reduction_kw),
                decision(&row.decision).into(),
                self.label().into(),
            ];
            csv.push_str(&fields.join(","));
            csv.push_str("\r\n");
        }
        csv
    }
}

fn csv_asset(value: &str) -> String {
    let starts_formula = value.trim_start().starts_with(['=', '+', '-', '@'])
        || value.starts_with(['\t', '\r', '\n']);
    let prefix = if starts_formula { "'" } else { "" };
    format!("\"{prefix}{}\"", value.replace('"', "\"\""))
}

const KST: FixedOffset = FixedOffset::east_opt(9 * 3600).expect("valid offset");

pub(crate) fn current_month(now: DateTime<Utc>) -> String {
    now.with_timezone(&KST).format("%Y-%m").to_string()
}

pub(crate) fn valid_month(month: &str) -> bool {
    let bytes = month.as_bytes();
    bytes.len() == 7
        && bytes[4] == b'-'
        && bytes[..4].iter().all(u8::is_ascii_digit)
        && bytes[..4] != *b"0000"
        && matches!(
            (bytes[5], bytes[6]),
            (b'0', b'1'..=b'9') | (b'1', b'0'..=b'2')
        )
}

pub(crate) fn valid_version(version: &str) -> bool {
    !version.is_empty()
        && version.len() <= 128
        && version
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Coverage {
    complete_month: bool,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Source {
    snapshot_at_utc: Option<DateTime<Utc>>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Settlement {
    asset_id: String,
    valid_from: Option<DateTime<Utc>>,
    valid_until: Option<DateTime<Utc>>,
    requested_reduction_kw: Option<f64>,
    observed_reduction_kw: Option<f64>,
    meter_count: Option<u64>,
    decision: String,
}

fn kst(time: &Option<DateTime<Utc>>) -> String {
    time.map_or_else(
        || "—".into(),
        |time| {
            time.with_timezone(&KST)
                .format("%m/%d %H:%M KST")
                .to_string()
        },
    )
}

fn kw(value: &Option<f64>) -> String {
    value.map_or_else(|| "—".into(), |value| format!("{value:.3}"))
}

fn decision(value: &str) -> &'static str {
    match value {
        "compliant" => "이행",
        "non_compliant" => "미이행",
        "pending" => "보류",
        _ => "미확인",
    }
}

#[derive(Template)]
#[template(path = "report.html")]
pub(crate) struct ReportPage<'a> {
    pub report: Option<SettlementReport>,
    pub message: &'static str,
    pub has_raw: bool,
    pub month: &'a str,
    pub version: &'a str,
    pub viewer: &'a Viewer,
    pub console: &'a str,
}

#[derive(Template)]
#[template(path = "report-archive.html")]
pub(crate) struct ArchivePage<'a> {
    pub viewer: &'a Viewer,
    pub console: &'a str,
    pub month: String,
    pub versions: Vec<String>,
    pub truncated: bool,
    pub message: &'static str,
}

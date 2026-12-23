use askama::Template;
use chrono::{DateTime, FixedOffset, Utc};
use serde::Deserialize;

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
    decision: String,
}

fn kst(time: &Option<DateTime<Utc>>) -> String {
    time.map_or_else(
        || "—".into(),
        |time| {
            const KST: FixedOffset = FixedOffset::east_opt(9 * 3600).expect("valid offset");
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
pub(crate) struct ReportPage {
    pub report: Option<SettlementReport>,
    pub message: &'static str,
    pub has_raw: bool,
}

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
    operating_results: Vec<OperatingResult>,
    delivery_evidence: Vec<DeliveryEvidence>,
    recommendations: Vec<Recommendation>,
}

impl SettlementReport {
    fn has_rehearsal(&self) -> bool {
        self.sample_only == Some(true)
            && !(self.operating_results.is_empty()
                && self.delivery_evidence.is_empty()
                && self.recommendations.is_empty())
    }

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
            "\u{feff}설비,지시 시작(KST),지시 종료(KST),요청 감축량(kW),관측 감축량(kW),이행 판정,정산 구분,관측 편차(kW),관측 결과,허용오차(kW),구간 평균 오차 판정,종합 판정\r\n",
        );
        for row in &self.settlements {
            let (deviation, quality) = row.observed_deviation();
            let fields = [
                csv_asset(&row.asset_id),
                kst(&row.valid_from),
                kst(&row.valid_until),
                kw(&row.requested_reduction_kw),
                kw(&row.observed_reduction_kw),
                decision(&row.decision).into(),
                self.label().into(),
                deviation.unwrap_or_default(),
                quality.into(),
                kw(&row.tracking_limit()),
                tracking_label(row.within_tracking_band()).into(),
                combined_label(&row.decision, row.within_tracking_band()).into(),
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
const TRACKING_BAND_FRACTION: f64 = 0.05;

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
    instruction_id: Option<String>,
    baseline_kw: Option<f64>,
    average_power_kw: Option<f64>,
    forecast_kw: Option<f64>,
    forecast_version: Option<String>,
    valid_from: Option<DateTime<Utc>>,
    valid_until: Option<DateTime<Utc>>,
    requested_reduction_kw: Option<f64>,
    observed_reduction_kw: Option<f64>,
    meter_count: Option<u64>,
    decision: String,
}

impl Settlement {
    fn observed_deviation(&self) -> (Option<String>, &'static str) {
        match self.decision.as_str() {
            "compliant" | "non_compliant" => {
                observed_deviation(&self.requested_reduction_kw, &self.observed_reduction_kw)
            }
            _ => (None, "미확인"),
        }
    }

    fn control_target(&self) -> Option<f64> {
        Some(self.baseline_kw? - self.requested_reduction_kw?)
    }

    fn tracking_limit(&self) -> Option<f64> {
        tracking_limit(self.requested_reduction_kw)
    }

    fn within_tracking_band(&self) -> Option<bool> {
        within_tracking_band(
            self.requested_reduction_kw,
            self.observed_reduction_kw,
            &self.decision,
        )
    }
}

fn tracking_limit(requested: Option<f64>) -> Option<f64> {
    requested
        .filter(|kw| kw.is_finite() && *kw > 0.0)
        .map(|kw| kw * TRACKING_BAND_FRACTION)
}

fn within_tracking_band(
    requested: Option<f64>,
    observed: Option<f64>,
    decision: &str,
) -> Option<bool> {
    if !matches!(decision, "compliant" | "non_compliant") {
        return None;
    }
    let limit = tracking_limit(requested)?;
    let requested = requested?;
    let observed = observed.filter(|kw| kw.is_finite())?;
    let error = (observed - requested).abs();
    let arithmetic_margin = f64::EPSILON * requested.max(observed.abs());
    Some(error <= limit + arithmetic_margin)
}

fn tracking_label(within: Option<bool>) -> &'static str {
    match within {
        Some(true) => "허용오차 이내",
        Some(false) => "허용오차 초과",
        None => "오차 판정 보류",
    }
}

fn combined_label(decision: &str, within: Option<bool>) -> &'static str {
    match (decision, within) {
        ("compliant", Some(true)) => "두 기준 충족",
        ("non_compliant", _) | ("compliant", Some(false)) => "기준 미충족",
        _ => "판정 보류",
    }
}

fn observed_deviation(
    requested: &Option<f64>,
    observed: &Option<f64>,
) -> (Option<String>, &'static str) {
    let Some((requested, observed)) = requested.zip(*observed) else {
        return (None, "미확인");
    };
    if requested <= 0.0 {
        return (None, "미확인");
    }
    let delta_milli = (observed * 1000.0).round() - (requested * 1000.0).round();
    if !delta_milli.is_finite() {
        return (None, "미확인");
    }
    if delta_milli == 0.0 {
        return (Some("0.000".into()), "표시 정밀도 내 일치");
    }
    let label = if delta_milli > 0.0 {
        "요청 초과"
    } else {
        "감축 미달"
    };
    (Some(format!("{:+.3}", delta_milli / 1000.0)), label)
}

#[derive(Deserialize)]
struct OperatingResult {
    instruction_id: String,
    kind: String,
    asset_id: String,
    effective_start: Option<DateTime<Utc>>,
    effective_end: Option<DateTime<Utc>>,
    requested_kw: Option<f64>,
    observed_kw: Option<f64>,
    energy_kwh: Option<f64>,
    final_soc_pct: Option<f64>,
    job_id: Option<String>,
    deadline_met: Option<bool>,
    decision: String,
}

#[derive(Deserialize)]
pub(crate) struct VirtualReport {
    pub schema_version: u16,
    pub virtual_only: bool,
    operating_results: Vec<VirtualOperatingResult>,
}

impl VirtualReport {
    pub(crate) fn valid(&self) -> bool {
        self.schema_version == 1
            && self.virtual_only
            && !self.operating_results.is_empty()
            && self.operating_results.iter().all(|row| row.is_virtual)
    }
}

#[derive(Deserialize)]
struct VirtualOperatingResult {
    #[serde(rename = "virtual")]
    is_virtual: bool,
    #[serde(flatten)]
    operating: OperatingResult,
    ack_at: Option<DateTime<Utc>>,
    observed_average_kw: Option<f64>,
    baseline_kw: Option<f64>,
    samples: usize,
    expected_samples: usize,
    initial_soc_pct: Option<f64>,
}

impl VirtualOperatingResult {
    fn tracking_limit(&self) -> Option<f64> {
        tracking_limit(self.operating.requested_kw)
    }

    fn within_tracking_band(&self) -> Option<bool> {
        if self.samples == 0 || self.samples != self.expected_samples {
            return None;
        }
        within_tracking_band(
            self.operating.requested_kw,
            self.operating.observed_kw,
            &self.operating.decision,
        )
    }
}

#[derive(Deserialize)]
struct DeliveryEvidence {
    instruction_id: String,
    site: String,
    epoch: u64,
    at: Option<DateTime<Utc>>,
    ack: String,
}

#[derive(Deserialize)]
struct Recommendation {
    job_id: String,
    start: Option<DateTime<Utc>>,
    baseline_peak_kw: Option<f64>,
    recommended_peak_kw: Option<f64>,
    simulated_baseline_peak_kw: Option<f64>,
    simulated_recommended_peak_kw: Option<f64>,
    deadline_met: Option<bool>,
    forecast_version: String,
}

fn instruction_kind(kind: &str) -> &'static str {
    match kind {
        "solar_curtail" => "태양광 감축",
        "ess_charge" => "ESS 충전",
        "ess_discharge" => "ESS 방전",
        "datacenter_load_shift" => "데이터센터 작업 이동",
        "dc_workload" => "데이터센터 작업 부하",
        _ => "기타 지시",
    }
}

fn delivery_outcome(ack: &str) -> &'static str {
    match ack {
        "acked" => "시험 ACK",
        "approval_required" => "승인 대기",
        "stale_epoch" => "이전 운영권으로 도착",
        "duplicate" => "중복 수신 · 추가 실행 0건",
        "conflicting_instruction" => "동일 ID와 다른 본문",
        "expired" => "유효시간 만료",
        "storage_soc_limit" => "충전율 한도 초과",
        "storage_power_limit" => "ESS 출력 한도 초과",
        "job_deadline_or_already_running" => "마감 초과 또는 실행 중",
        _ => "검증에서 차단",
    }
}

fn deadline_status(deadline_met: &Option<bool>) -> &'static str {
    match deadline_met {
        Some(true) => "마감 준수",
        Some(false) => "마감 초과",
        None => "마감 확인 불가",
    }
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
        "pending" | "held" => "보류",
        _ => "미확인",
    }
}

#[derive(Template)]
#[template(path = "report.html")]
pub(crate) struct ReportPage<'a> {
    pub report: Option<SettlementReport>,
    pub virtual_report: Option<VirtualReport>,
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

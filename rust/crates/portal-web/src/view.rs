use askama::Template;
use chrono::{DateTime, FixedOffset, SecondsFormat, TimeDelta, TimeZone};
use serde::Deserialize;

use crate::sites::SiteMap;

const KST: FixedOffset = FixedOffset::east_opt(9 * 3600).expect("valid offset");

#[derive(Deserialize)]
#[serde(default)]
pub struct Asset {
    pub asset_id: String,
    pub count: i64,
    pub avg_kw: f64,
    pub min_kw: f64,
    pub max_kw: f64,
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub struct Metering {
    pub tenant_id: String,
    pub minute: String,
    pub assets: Vec<Asset>,
}

impl Default for Asset {
    fn default() -> Self {
        Self {
            asset_id: String::new(),
            count: 0,
            avg_kw: 0.0,
            min_kw: 0.0,
            max_kw: 0.0,
        }
    }
}

pub fn rfc3339<Tz: TimeZone>(time: &DateTime<Tz>) -> String {
    let text = time.to_rfc3339_opts(SecondsFormat::Nanos, true);
    let (seconds, rest) = text.split_once('.').unwrap_or((&text, ""));
    let (fraction, zone) = rest.split_at(rest.len().min(9));
    match fraction.trim_end_matches('0') {
        "" => format!("{seconds}{zone}"),
        fraction => format!("{seconds}.{fraction}{zone}"),
    }
}

impl Metering {
    pub fn empty(tenant: &str) -> Self {
        Self {
            tenant_id: tenant.to_owned(),
            ..Self::default()
        }
    }

    fn kst(&self) -> Option<DateTime<FixedOffset>> {
        let minute = DateTime::parse_from_rfc3339(&self.minute).ok()?;
        Some(minute.with_timezone(&KST))
    }

    pub fn minute_kst(&self) -> String {
        self.kst()
            .map_or_else(|| self.minute.clone(), |minute| rfc3339(&minute))
    }

    pub fn coverage_end(&self) -> Option<DateTime<FixedOffset>> {
        self.kst()?.checked_add_signed(TimeDelta::minutes(1))
    }

    pub fn max_kw(&self) -> f64 {
        let outputs = self.assets.iter().map(|asset| asset.avg_kw.abs());
        outputs.fold(0.0, f64::max)
    }

    pub fn total_kw(&self) -> f64 {
        self.assets
            .iter()
            .fold(0.0, |total, asset| total + asset.avg_kw)
    }

    pub fn total_count(&self) -> i64 {
        self.assets.iter().map(|asset| asset.count).sum()
    }
}

fn percent(value: f64, largest: f64) -> String {
    if largest <= 0.0 {
        return "0".into();
    }
    format!("{:.0}", (value.abs() / largest * 100.0).min(100.0))
}

#[derive(Template)]
#[template(path = "metering.html")]
pub struct MeteringPage<'a> {
    pub view: &'a Metering,
    pub map: Option<SiteMap>,
}

#[derive(Template)]
#[template(path = "portal.html")]
pub struct HomePage<'a> {
    pub view: &'a Metering,
    pub map: Option<SiteMap>,
    pub reports: bool,
    pub status_card: bool,
    pub refresh: bool,
    pub unavailable: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scales_bars() {
        for (value, largest, want) in [
            (50.0, 100.0, "50"),
            (-120.0, 120.0, "100"),
            (5.0, 0.0, "0"),
            (300.0, 100.0, "100"),
        ] {
            assert_eq!(percent(value, largest), want);
        }
    }

    #[test]
    fn trims_fractions_and_keeps_offsets() {
        for text in [
            "2026-12-20T23:00:00Z",
            "2026-12-20T23:00:00.12+09:00",
            "2026-12-20T23:00:00.000000001Z",
        ] {
            assert_eq!(rfc3339(&DateTime::parse_from_rfc3339(text).unwrap()), text);
        }
    }
}

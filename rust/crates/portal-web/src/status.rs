use anyhow::{Result, bail};
use chrono::{DateTime, FixedOffset, TimeDelta, Utc};
use serde::{Deserialize, Serialize, Serializer};

use jammy_common::timefmt::rfc3339;

use crate::view::Metering;

const MAX_AGE: TimeDelta = TimeDelta::minutes(3);
const CLOCK_SKEW: TimeDelta = TimeDelta::seconds(30);

#[derive(Clone, Copy, Deserialize)]
pub struct Time(DateTime<FixedOffset>);

impl Serialize for Time {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&rfc3339(&self.0))
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
enum ServiceState {
    Available,
    Degraded,
    Unavailable,
    Checking,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
enum DataState {
    Fresh,
    Stale,
    Partial,
    Checking,
}

#[derive(Deserialize, Serialize)]
struct Service {
    state: ServiceState,
}

#[derive(Deserialize, Serialize)]
struct Window {
    start: Time,
    end: Time,
}

#[derive(Deserialize, Serialize)]
struct Data {
    state: DataState,
    as_of: Option<Time>,
    #[serde(skip_serializing_if = "Option::is_none")]
    affected_window: Option<Window>,
}

#[derive(Deserialize, Serialize)]
pub struct Status {
    service: Service,
    data: Data,
    last_checked_at: Option<Time>,
}

pub(crate) struct StatusLabels {
    pub service: &'static str,
    pub data: &'static str,
    pub as_of: Option<String>,
    pub last_checked: Option<String>,
    pub affected_window: Option<String>,
}

impl Default for StatusLabels {
    fn default() -> Self {
        Self {
            service: "확인 중",
            data: "확인 중",
            as_of: None,
            last_checked: None,
            affected_window: None,
        }
    }
}

fn kst(time: Time) -> String {
    const KST: FixedOffset = FixedOffset::east_opt(9 * 3600).expect("valid offset");
    time.0
        .with_timezone(&KST)
        .format("%m/%d %H:%M KST")
        .to_string()
}

impl Status {
    pub(crate) fn from_metering(view: Option<&Metering>, now: DateTime<Utc>) -> Self {
        let as_of = view
            .filter(|view| !view.assets.is_empty())
            .and_then(Metering::coverage_end)
            .filter(|end| *end <= now)
            .map(Time);
        let mut status = Self {
            service: Service {
                state: ServiceState::Available,
            },
            data: Data {
                state: if as_of.is_some() {
                    DataState::Fresh
                } else {
                    DataState::Checking
                },
                as_of,
                affected_window: None,
            },
            last_checked_at: Some(Time(now.fixed_offset())),
        };
        status.apply_freshness(now);
        status
    }

    pub(crate) fn labels(&self) -> StatusLabels {
        StatusLabels {
            service: match self.service.state {
                ServiceState::Available => "이용 가능",
                ServiceState::Degraded => "일부 기능 저하",
                ServiceState::Unavailable => "이용 불가",
                ServiceState::Checking => "확인 중",
            },
            data: match self.data.state {
                DataState::Fresh => "최근 계량 반영됨",
                DataState::Stale => "계량 반영 지연",
                DataState::Partial => "일부 계량 확인 중",
                DataState::Checking => "확인 중",
            },
            as_of: self.data.as_of.map(kst),
            last_checked: self.last_checked_at.map(kst),
            affected_window: self
                .data
                .affected_window
                .as_ref()
                .map(|window| format!("{}–{}", kst(window.start), kst(window.end))),
        }
    }

    pub fn parse(raw: &[u8], now: DateTime<Utc>) -> Result<Self> {
        let mut status: Self = serde_json::from_slice(raw)?;
        let data = &mut status.data;
        let dated = data.as_of.is_some() && status.last_checked_at.is_some();
        if data.state != DataState::Checking && !dated {
            bail!("public status without timestamps");
        }
        let partial = data.state == DataState::Partial;
        data.affected_window
            .take_if(|window| !partial || window.start.0 >= window.end.0);
        status.apply_freshness(now);
        Ok(status)
    }

    fn apply_freshness(&mut self, now: DateTime<Utc>) {
        let ahead = |time: Time| time.0 > now + CLOCK_SKEW;
        let old = |time: Time| now.signed_duration_since(time.0) > MAX_AGE;
        self.last_checked_at.take_if(|checked| ahead(*checked));
        if self.last_checked_at.is_none_or(old) {
            self.service.state = ServiceState::Checking;
            self.data = Data {
                state: DataState::Checking,
                as_of: None,
                affected_window: None,
            };
            return;
        }
        match self.data.as_of {
            Some(as_of) if self.data.state == DataState::Fresh => {
                if ahead(as_of) {
                    self.data.state = DataState::Checking;
                    self.data.as_of = None;
                } else if old(as_of) {
                    self.data.state = DataState::Stale;
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_snapshots_are_not_reported_as_fresh() {
        use {DataState as D, ServiceState as S};
        let now: DateTime<Utc> = "2026-12-20T12:00:00Z".parse().unwrap();
        for (checked, metering, service, data) in [
            (60, 120, S::Available, D::Fresh),
            (180, 180, S::Available, D::Fresh),
            (600, 660, S::Checking, D::Checking),
            (60, 600, S::Available, D::Stale),
            (-30, -30, S::Available, D::Fresh),
            (-60, 60, S::Checking, D::Checking),
            (60, -60, S::Available, D::Checking),
        ] {
            let text = |age| (now - TimeDelta::seconds(age)).to_rfc3339();
            let raw = format!(
                r#"{{"service":{{"state":"available"}},"data":{{"state":"fresh","as_of":"{}"}},"last_checked_at":"{}"}}"#,
                text(metering),
                text(checked)
            );
            let status = Status::parse(raw.as_bytes(), now).unwrap();
            assert_eq!((status.service.state, status.data.state), (service, data));
            assert_eq!(status.data.as_of.is_none(), data == D::Checking);
            assert_eq!(status.last_checked_at.is_none(), checked == -60);
        }
    }

    #[test]
    fn keeps_only_the_public_fields() {
        let now: DateTime<Utc> = "2026-12-20T12:00:00Z".parse().unwrap();
        let raw = r#"{"service":{"state":"available"},"data":{"state":"partial","as_of":"2026-12-20T11:59:00.5Z","affected_window":{"start":"2026-12-20T20:58:00+09:00","end":"2026-12-20T11:59:00Z"}},"last_checked_at":"2026-12-20T12:00:00Z""#;
        let status = Status::parse(format!(r#"{raw},"alertname":"x"}}"#).as_bytes(), now).unwrap();
        assert_eq!(serde_json::to_string(&status).unwrap(), format!("{raw}}}"));
        let reversed = raw.replace("20:58", "21:58") + "}";
        let status = Status::parse(reversed.as_bytes(), now).unwrap();
        assert!(status.data.affected_window.is_none());
        for bad in [
            r#"{"service":{"state":"weird"},"data":{"state":"fresh"}}"#,
            r#"{"service":{"state":"available"},"data":{"state":"fresh"}}"#,
            "nope",
        ] {
            assert!(Status::parse(bad.as_bytes(), now).is_err(), "{bad}");
        }
    }
}

use chrono::{DateTime, SecondsFormat, SubsecRound, TimeZone, Utc};

pub fn isoformat(time: DateTime<Utc>) -> String {
    let time = time.trunc_subsecs(6);
    let format = if time.timestamp_subsec_micros() == 0 {
        "%Y-%m-%dT%H:%M:%S+00:00"
    } else {
        "%Y-%m-%dT%H:%M:%S%.6f+00:00"
    };
    time.format(format).to_string()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isoformat_matches_python() {
        for (input, want) in [
            ("2026-11-23T01:00:00Z", "2026-11-23T01:00:00+00:00"),
            ("2026-11-23T10:00:00+09:00", "2026-11-23T01:00:00+00:00"),
            (
                "2026-11-23T01:00:00.00012Z",
                "2026-11-23T01:00:00.000120+00:00",
            ),
            (
                "2026-11-23T01:00:00.500000999Z",
                "2026-11-23T01:00:00.500000+00:00",
            ),
            (
                "2026-11-23T01:00:00.000000999Z",
                "2026-11-23T01:00:00+00:00",
            ),
        ] {
            let time = DateTime::parse_from_rfc3339(input).unwrap().to_utc();
            assert_eq!(isoformat(time), want);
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

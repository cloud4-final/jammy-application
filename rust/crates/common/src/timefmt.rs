use chrono::{DateTime, SubsecRound, Utc};

pub fn isoformat(time: DateTime<Utc>) -> String {
    let time = time.trunc_subsecs(6);
    let format = if time.timestamp_subsec_micros() == 0 {
        "%Y-%m-%dT%H:%M:%S+00:00"
    } else {
        "%Y-%m-%dT%H:%M:%S%.6f+00:00"
    };
    time.format(format).to_string()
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
}

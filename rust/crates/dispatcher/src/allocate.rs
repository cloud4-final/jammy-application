use std::cmp::Reverse;
use std::collections::BTreeMap;

pub type Shares = BTreeMap<String, i64>;

pub fn proportional(target_milli: i64, capacity: &Shares) -> Shares {
    let target = target_milli.max(0) as u128;
    let total: u128 = capacity.values().map(|value| (*value).max(0) as u128).sum();
    if target >= total {
        let whole = capacity.iter();
        return whole
            .map(|(asset, value)| (asset.clone(), (*value).max(0)))
            .collect();
    }
    let mut shares: Vec<_> = capacity
        .iter()
        .map(|(asset, value)| {
            let value = (*value).max(0) as u128;
            let scaled = target * value;
            (Reverse((scaled % total, value)), asset, scaled / total)
        })
        .collect();
    shares.sort_unstable();
    let assigned: u128 = shares.iter().map(|(_, _, base)| base).sum();
    let remaining = (target - assigned) as usize;
    let shares = shares.into_iter().enumerate();
    shares
        .map(|(index, (_, asset, base))| {
            (asset.clone(), base as i64 + i64::from(index < remaining))
        })
        .collect()
}

pub fn ranked<'a>(target_milli: i64, assets: impl Iterator<Item = (&'a str, f64)>) -> Shares {
    let mut remaining = target_milli;
    assets
        .map(|(asset, power)| {
            let share = milli(power).min(remaining);
            remaining -= share;
            (asset.to_owned(), share)
        })
        .collect()
}

fn milli(power: f64) -> i64 {
    if power <= 0.0 {
        return 0;
    }
    let text = power.to_string();
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    let digits = format!("{whole}{:0<3.3}", fraction);
    digits.parse().unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;

    fn text_milli(text: &str) -> i64 {
        let value = milli(text.trim_start_matches('-').parse().unwrap());
        if text.starts_with('-') { -value } else { value }
    }

    fn check(raw: &str, allocate: impl Fn(i64, &[(String, String)]) -> Shares) {
        let cases: Vec<Value> = serde_json::from_str(raw).unwrap();
        assert!(!cases.is_empty());
        for case in cases {
            let field = |value: &Value, name: &str| value[name].as_str().unwrap().to_owned();
            let target = text_milli(&field(&case, "target_kw"));
            let assets: Vec<_> = case["assets"]
                .as_array()
                .unwrap()
                .iter()
                .map(|asset| (field(asset, "asset_id"), field(asset, "power_kw")))
                .collect();
            let shares = allocate(target, &assets);
            let actual: BTreeMap<_, _> = shares
                .iter()
                .map(|(asset, share)| {
                    (
                        asset.clone(),
                        Value::from(jammy_common::instruction::format_kw(*share)),
                    )
                })
                .collect();
            let expected: BTreeMap<String, Value> =
                serde_json::from_value(case["expected"].clone()).unwrap();
            assert_eq!(actual, expected, "{case}");
            if case["expected_status"] == "dispatched" {
                assert_eq!(shares.values().sum::<i64>(), target, "{case}");
            }
        }
    }

    #[test]
    fn matches_the_contract_cases() {
        check(
            include_str!("../../../../contracts/testdata/allocation_cases.json"),
            |target, assets| {
                let assets = assets.iter();
                let capacity = assets.map(|(asset, power)| (asset.clone(), text_milli(power)));
                proportional(target, &capacity.collect())
            },
        );
        check(
            include_str!("../../../../contracts/testdata/ranking_allocation_cases.json"),
            |target, assets| {
                let assets = assets.iter();
                ranked(
                    target,
                    assets.map(|(asset, power)| (asset.as_str(), power.parse().unwrap())),
                )
            },
        );
    }

    #[test]
    fn conserves_the_target_without_exceeding_power() {
        let limits = [-1, 0, 1, 2, 5, 7, 1001, 99_999_999_999_999];
        for a in limits {
            for b in limits {
                for c in limits {
                    let capacity =
                        Shares::from([("a".into(), a), ("b".into(), b), ("c".into(), c)]);
                    let total: i64 = capacity.values().map(|value| (*value).max(0)).sum();
                    for target in [0, 1, 3, 8, 1337, 99_999_999_999_999] {
                        let shares = proportional(target, &capacity);
                        assert_eq!(shares.values().sum::<i64>(), target.min(total));
                        for (asset, share) in &shares {
                            assert!((0..=capacity[asset].max(0)).contains(share));
                        }
                    }
                }
            }
        }
        for target in 1..9 {
            for first in -1..6 {
                for second in -1..6 {
                    let assets = [("b", first), ("a", second)];
                    let powers = assets.map(|(asset, power)| (asset, f64::from(power) / 1000.0));
                    let shares = ranked(target, powers.into_iter());
                    let available = i64::from(first.max(0) + second.max(0));
                    assert_eq!(shares.values().sum::<i64>(), target.min(available));
                }
            }
        }
    }

    #[test]
    fn truncates_the_shortest_decimal() {
        for (power, want) in [
            (-1.0, 0),
            (0.0, 0),
            (0.001, 1),
            (0.0019, 1),
            (0.29, 290),
            (1.337, 1337),
            (40.0, 40_000),
            (0.1 + 0.2, 300),
            (123.4567, 123_456),
        ] {
            assert_eq!(milli(power), want, "{power}");
        }
    }
}

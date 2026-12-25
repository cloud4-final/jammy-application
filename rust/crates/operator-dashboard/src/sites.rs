use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

const WEST: f64 = 125.6;
const EAST: f64 = 129.8;
const SOUTH: f64 = 33.0;
const NORTH: f64 = 38.7;

#[derive(Deserialize, Serialize)]
pub struct Site {
    #[serde(default)]
    pub name: String,
    pub lat: f64,
    pub lon: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub test_location: bool,
}

pub type Sites = BTreeMap<String, Site>;

pub fn load(path: &str) -> Result<Sites> {
    if path.is_empty() {
        return Ok(Sites::new());
    }
    let data = std::fs::read(path).context("read asset sites")?;
    let sites: Sites = serde_json::from_slice(&data).context("parse asset sites")?;
    for (id, site) in &sites {
        let inside = (SOUTH..=NORTH).contains(&site.lat) && (WEST..=EAST).contains(&site.lon);
        if id.is_empty() || !inside {
            bail!("asset site outside the map: {id}");
        }
    }
    Ok(sites)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loads_only_sites_on_the_map() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("sites.json");
        let path = path.to_str().unwrap();
        assert!(load("").unwrap().is_empty());
        assert!(load("/missing").is_err());
        for (body, valid) in [
            (
                r#"{"plant-a":{"name":"전남 해남","lat":34.57,"lon":126.6}}"#,
                true,
            ),
            (
                r#"{"plant-a":{"name":"도쿄","lat":35.68,"lon":139.7}}"#,
                false,
            ),
            (r#"{"":{"lat":34.57,"lon":126.6}}"#, false),
            (r#"{"plant-a":{"name":"전남 해남"}}"#, false),
            (r#"{"plant-a":"#, false),
        ] {
            std::fs::write(path, body).unwrap();
            assert_eq!(load(path).is_ok(), valid, "{body}");
        }
    }
}

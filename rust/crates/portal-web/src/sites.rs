use std::collections::HashMap;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::input;
use crate::view::Metering;

const WEST: f64 = 125.6;
const EAST: f64 = 129.8;
const SOUTH: f64 = 33.0;
const NORTH: f64 = 38.7;
const SCALE: f64 = 60.0;
const LATITUDE_STRETCH: f64 = 1.24;

const MAINLAND: [(f64, f64); 29] = [
    (126.6, 37.78),
    (127.0, 38.0),
    (127.5, 38.3),
    (128.0, 38.35),
    (128.35, 38.6),
    (128.6, 38.2),
    (128.9, 37.75),
    (129.2, 37.35),
    (129.4, 37.0),
    (129.45, 36.6),
    (129.55, 36.0),
    (129.45, 35.6),
    (129.3, 35.3),
    (129.05, 35.05),
    (128.6, 34.9),
    (128.4, 34.8),
    (128.0, 34.85),
    (127.7, 34.7),
    (127.3, 34.5),
    (127.0, 34.5),
    (126.5, 34.3),
    (126.35, 34.8),
    (126.4, 35.5),
    (126.6, 35.95),
    (126.5, 36.3),
    (126.15, 36.85),
    (126.3, 36.98),
    (126.45, 37.0),
    (126.6, 37.45),
];
const JEJU: [(f64, f64); 5] = [
    (126.15, 33.3),
    (126.5, 33.2),
    (126.95, 33.35),
    (126.8, 33.55),
    (126.3, 33.5),
];

#[derive(Clone, Deserialize)]
pub struct Site {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub lat: f64,
    #[serde(default)]
    pub lon: f64,
    #[serde(default)]
    pub test_location: bool,
}

pub type Sites = HashMap<String, Site>;

pub struct Point {
    pub id: String,
    pub name: String,
    pub kind: &'static str,
    pub kind_label: &'static str,
    pub test_location: bool,
    pub x: f64,
    pub y: f64,
    pub r: f64,
    pub charging: bool,
    pub label_on_left: bool,
}

pub struct SiteMap {
    pub width: f64,
    pub height: f64,
    pub land: [String; 2],
    pub points: Vec<Point>,
    pub unplaced: Vec<String>,
}

impl SiteMap {
    pub fn has_test_locations(&self) -> bool {
        self.points.iter().any(|point| point.test_location)
    }
}

fn x(lon: f64) -> f64 {
    (lon - WEST) * SCALE
}

fn y(lat: f64) -> f64 {
    (NORTH - lat) * SCALE * LATITUDE_STRETCH
}

fn outline(points: &[(f64, f64)]) -> String {
    let points = points.iter().enumerate().map(|(index, (lon, lat))| {
        let command = if index == 0 { 'M' } else { 'L' };
        format!("{command}{:.1} {:.1} ", x(*lon), y(*lat))
    });
    points.collect::<String>() + "Z"
}

pub async fn load(path: &str) -> Result<Sites> {
    if path.is_empty() {
        return Ok(Sites::new());
    }
    let data = input::read(path).await.context("read asset sites")?;
    let sites: Sites = serde_json::from_slice(&data).context("parse asset sites")?;
    for (id, site) in &sites {
        let inside = (SOUTH..=NORTH).contains(&site.lat) && (WEST..=EAST).contains(&site.lon);
        if id.is_empty() || !inside {
            bail!("asset site outside the map: {id}");
        }
    }
    Ok(sites)
}

pub fn place(view: &Metering, sites: &Sites) -> Option<SiteMap> {
    let mut map = SiteMap {
        width: x(EAST),
        height: y(SOUTH),
        land: [outline(&MAINLAND), outline(&JEJU)],
        points: Vec::new(),
        unplaced: Vec::new(),
    };
    let largest = view.max_kw();
    for asset in &view.assets {
        let Some(site) = sites.get(&asset.asset_id) else {
            map.unplaced.push(asset.asset_id.clone());
            continue;
        };
        let share = if largest > 0.0 {
            (asset.avg_kw.abs() / largest).sqrt()
        } else {
            0.0
        };
        let x = x(site.lon);
        map.points.push(Point {
            id: asset.asset_id.clone(),
            name: if site.name.trim().is_empty() {
                asset.asset_id.clone()
            } else {
                site.name.clone()
            },
            kind: match asset.kind.as_str() {
                "ess" => "ess",
                "datacenter" => "datacenter",
                _ => "solar",
            },
            kind_label: asset.kind_label(),
            test_location: site.test_location,
            x,
            y: y(site.lat),
            r: 5.0 + 13.0 * share,
            charging: asset.avg_kw < 0.0 && !asset.is_load(),
            label_on_left: x > map.width * 0.6,
        });
    }
    (!map.points.is_empty()).then_some(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn loads_only_sites_on_the_map() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("sites.json");
        let path = path.to_str().unwrap();
        assert!(load("").await.unwrap().is_empty());
        for (body, valid) in [
            (
                r#"{"plant-a":{"name":"전남 해남","lat":34.57,"lon":126.6}}"#,
                true,
            ),
            (
                r#"{"plant-a":{"name":"도쿄","lat":35.68,"lon":139.7}}"#,
                false,
            ),
            (r#"{"plant-a":"#, false),
        ] {
            std::fs::write(path, body).unwrap();
            assert_eq!(load(path).await.is_ok(), valid, "{body}");
        }
    }
}

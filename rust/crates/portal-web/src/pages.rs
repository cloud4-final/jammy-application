use askama::Template;

use crate::sites::{Site, SiteMap};
use crate::status::StatusLabels;
use crate::view::{Asset, Metering};

#[derive(Template)]
#[template(path = "welcome.html")]
pub(crate) struct Welcome;

#[derive(Template)]
#[template(path = "service-status.html")]
pub(crate) struct ServicePage {
    pub status: StatusLabels,
    pub notices: bool,
}

#[derive(Template)]
#[template(path = "plants.html")]
pub(crate) struct PlantsPage<'a> {
    pub view: &'a Metering,
    pub map: Option<SiteMap>,
    pub selected: Option<&'a Asset>,
    pub site: Option<&'a Site>,
    pub message: &'static str,
}

#[derive(Template)]
#[template(path = "account.html")]
pub(crate) struct AccountPage<'a> {
    pub username: &'a str,
    pub tenant: &'a str,
}

fn asset_url(asset_id: &str) -> String {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("asset", asset_id)
        .finish();
    format!("/plants?{query}")
}

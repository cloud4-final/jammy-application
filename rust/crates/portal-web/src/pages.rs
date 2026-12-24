use askama::Template;

use crate::portal::Viewer;
use crate::sites::{Site, SiteMap};
use crate::status::StatusLabels;
use crate::view::{Asset, Metering};

#[derive(Template)]
#[template(path = "login-head.html")]
pub(crate) struct LoginHead;

#[derive(Template)]
#[template(path = "welcome.html")]
pub(crate) struct Welcome<'a> {
    pub console: &'a str,
}

#[derive(Template)]
#[template(path = "service-status.html")]
pub(crate) struct ServicePage {
    pub status: StatusLabels,
    pub notices: bool,
}

#[derive(Template)]
#[template(path = "service.html")]
pub(crate) struct PortalService<'a> {
    pub status: StatusLabels,
    pub viewer: &'a Viewer,
    pub console: &'a str,
}

#[derive(Template)]
#[template(path = "problem.html")]
pub(crate) struct Problem<'a> {
    pub title: &'a str,
    pub message: &'a str,
    pub page: &'a str,
    pub back: (&'a str, &'a str),
    pub viewer: &'a Viewer,
    pub console: &'a str,
}

#[derive(Template)]
#[template(path = "public-problem.html")]
pub(crate) struct PublicProblem<'a> {
    pub title: &'a str,
    pub message: &'a str,
    pub login: bool,
}

#[derive(Template)]
#[template(path = "plants.html")]
pub(crate) struct PlantsPage<'a> {
    pub view: &'a Metering,
    pub viewer: &'a Viewer,
    pub map: Option<SiteMap>,
    pub selected: Option<&'a Asset>,
    pub site: Option<&'a Site>,
    pub message: &'static str,
    pub console: &'a str,
}

#[derive(Template)]
#[template(path = "account.html")]
pub(crate) struct AccountPage<'a> {
    pub viewer: &'a Viewer,
    pub console: &'a str,
}

fn asset_url(asset_id: &str) -> String {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("asset", asset_id)
        .finish();
    format!("/plants?{query}")
}

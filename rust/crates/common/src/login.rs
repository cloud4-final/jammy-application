use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use chrono::Utc;
use hmac::{Hmac, Mac};
use http::request::Parts;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use url::{Url, form_urlencoded};

use crate::basicauth;
use crate::config::lookup;
use crate::httpserver::read_body;

pub const LOGIN: &str = "/login";
pub const LOGOUT: &str = "/logout";
const SESSION: i64 = 8 * 3600;
const FORM_LIMIT: usize = 16 * 1024;
const FORM_TIMEOUT: Duration = Duration::from_secs(5);
const NEXT_LIMIT: usize = 2048;
const ACCOUNT_FAILURES: u32 = 5;
const ADDRESS_FAILURES: u32 = 20;
const LONGEST_WAIT: u64 = 30;
const FORGET: Duration = Duration::from_secs(15 * 60);
const MAX_KEYS: usize = 4096;

const EXPIRED: &str = "로그인이 만료되었습니다. 다시 로그인해 주세요.";
const MISSING: &str = "계정과 비밀번호를 입력해 주세요.";
const REFUSED: &str = "계정 또는 비밀번호가 맞지 않습니다.";
const FOREIGN: &str = "이 화면에서 다시 로그인해 주세요.";

pub type Key = [u8; 32];

pub trait Accounts: Send + Sync {
    fn password(&self, name: &str) -> Option<&str>;

    fn accepts(&self, name: &str, password: &[u8]) -> bool {
        let expected = self.password(name);
        let compared = Sha256::digest(expected.unwrap_or_default());
        let matched = bool::from(Sha256::digest(password).ct_eq(&compared));
        matched && expected.is_some()
    }
}

pub struct Site {
    pub title: &'static str,
    pub cookie: &'static str,
    pub head: String,
    pub home: String,
}

#[derive(Clone)]
pub struct User {
    pub name: String,
    pub session: bool,
}

pub struct Login {
    site: Site,
    key: Key,
    attempts: Mutex<Attempts>,
}

pub fn key(name: &str) -> Result<Key> {
    let text = lookup(name, "")?;
    if text.is_empty() {
        return Ok(rand::random());
    }
    let key = STANDARD
        .decode(text)
        .ok()
        .and_then(|key| key.try_into().ok());
    key.ok_or_else(|| anyhow!("{name} must be 32 bytes in base64"))
}

pub fn wants_html(headers: &HeaderMap) -> bool {
    let accept = headers.get(header::ACCEPT);
    accept
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("text/html"))
}

pub fn is_browser(headers: &HeaderMap) -> bool {
    wants_html(headers)
        || text(headers, header::USER_AGENT).is_some_and(|agent| agent.contains("Mozilla/"))
}

pub fn is_visit(parts: &Parts) -> bool {
    parts.method == Method::GET
        && wants_html(&parts.headers)
        && !parts.headers.contains_key(header::AUTHORIZATION)
}

pub fn visit(parts: &Parts) -> Response {
    let target = parts.uri.path_and_query().map_or("/", |path| path.as_str());
    let next = local(target);
    if next == "/" {
        return see_other(LOGIN);
    }
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("next", &next)
        .finish();
    see_other(&format!("{LOGIN}?{query}"))
}

fn local(target: &str) -> String {
    let base = Url::parse("http://portal.invalid").expect("valid base");
    let safe = target.len() <= NEXT_LIMIT
        && target.starts_with('/')
        && !target.contains(|char: char| char == '\\' || char.is_control());
    let parsed = safe
        .then(|| base.join(target).ok())
        .flatten()
        .filter(|url| url.origin() == base.origin());
    let Some(url) = parsed else {
        return "/".into();
    };
    if url.path().starts_with("//") || matches!(url.path(), LOGIN | LOGOUT) {
        return "/".into();
    }
    match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_owned(),
    }
}

fn see_other(location: &str) -> Response {
    let headers = [
        (header::LOCATION, location),
        (header::CACHE_CONTROL, "no-store"),
    ];
    (StatusCode::SEE_OTHER, headers).into_response()
}

fn text(headers: &HeaderMap, name: impl http::header::AsHeaderName) -> Option<&str> {
    headers.get(name)?.to_str().ok()
}

fn is_https(headers: &HeaderMap) -> bool {
    text(headers, "x-forwarded-proto") == Some("https")
}

fn same_origin(headers: &HeaderMap) -> bool {
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let (Some(origin), None) = (origins.next(), origins.next()) else {
        return false;
    };
    let Some(host) = text(headers, header::HOST).filter(|host| !host.is_empty()) else {
        return false;
    };
    let scheme = if is_https(headers) { "https" } else { "http" };
    origin
        .as_bytes()
        .eq_ignore_ascii_case(format!("{scheme}://{host}").as_bytes())
}

fn address(parts: &Parts) -> Option<String> {
    let forwarded = parts.headers.get_all("x-forwarded-for").iter().next_back();
    let forwarded = forwarded
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.rsplit(',').next())
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let peer = parts.extensions.get::<ConnectInfo<SocketAddr>>();
    forwarded
        .map(str::to_owned)
        .or_else(|| peer.map(|ConnectInfo(peer)| peer.ip().to_string()))
}

fn escaped(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('[', "&#91;")
}

struct Attempt {
    failures: u32,
    last: Instant,
    until: Instant,
}

#[derive(Default)]
struct Attempts(HashMap<Key, Attempt>);

impl Attempts {
    fn wait(&self, key: &Key, now: Instant) -> Duration {
        self.0.get(key).map_or(Duration::ZERO, |attempt| {
            attempt.until.saturating_duration_since(now)
        })
    }

    fn fail(&mut self, key: Key, allowed: u32, now: Instant) {
        let fresh = |attempt: &Attempt| now.saturating_duration_since(attempt.last) < FORGET;
        if self.0.len() >= MAX_KEYS && !self.0.contains_key(&key) {
            self.0.retain(|_, attempt| fresh(attempt));
            if self.0.len() >= MAX_KEYS {
                let oldest = self.0.iter().min_by_key(|(_, attempt)| attempt.last);
                if let Some(oldest) = oldest.map(|(key, _)| *key) {
                    self.0.remove(&oldest);
                }
            }
        }
        let known = self.0.get(&key).filter(|attempt| fresh(attempt));
        let failures = known
            .map_or(0, |attempt| attempt.failures)
            .saturating_add(1);
        let wait = match failures.checked_sub(allowed) {
            Some(over) => (1 << over.min(5)).min(LONGEST_WAIT),
            None => 0,
        };
        let attempt = Attempt {
            failures,
            last: now,
            until: now + Duration::from_secs(wait),
        };
        self.0.insert(key, attempt);
    }
}

struct Form {
    name: String,
    password: String,
    next: String,
}

fn form(headers: &HeaderMap, body: &[u8]) -> Option<Form> {
    let media = text(headers, header::CONTENT_TYPE)?.split(';').next()?;
    if !media
        .trim()
        .eq_ignore_ascii_case("application/x-www-form-urlencoded")
    {
        return None;
    }
    let mut values: HashMap<_, _> = form_urlencoded::parse(body).into_owned().collect();
    let mut take = |name: &str| values.remove(name).unwrap_or_default();
    Some(Form {
        name: take("username"),
        password: take("password"),
        next: local(&take("next")),
    })
}

impl Login {
    pub fn new(site: Site, key: Key) -> Self {
        Self {
            site,
            key,
            attempts: Mutex::default(),
        }
    }

    fn mac(&self, name: &str, expires: &str, password: &str) -> Hmac<Sha256> {
        let password = hex::encode(Sha256::digest(password));
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).expect("any key length is valid");
        mac.update(format!("{}\n{name}\n{expires}\n{password}", self.site.cookie).as_bytes());
        mac
    }

    fn issue(&self, name: &str, password: &str, now: i64) -> String {
        let (name, expires) = (URL_SAFE_NO_PAD.encode(name), (now + SESSION).to_string());
        let mac = self.mac(&name, &expires, password).finalize().into_bytes();
        format!("{name}.{expires}.{}", URL_SAFE_NO_PAD.encode(mac))
    }

    fn open(&self, token: &str, accounts: &dyn Accounts, now: i64) -> Option<String> {
        let mut parts = token.splitn(3, '.');
        let (encoded, expires, mac) = (parts.next()?, parts.next()?, parts.next()?);
        let name = String::from_utf8(URL_SAFE_NO_PAD.decode(encoded).ok()?).ok()?;
        let password = accounts.password(&name)?;
        let mac = URL_SAFE_NO_PAD.decode(mac).ok()?;
        self.mac(encoded, expires, password)
            .verify_slice(&mac)
            .ok()?;
        (expires.parse::<i64>().ok()? > now).then_some(name)
    }

    fn session(&self, headers: &HeaderMap, accounts: &dyn Accounts) -> Option<String> {
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .filter(|(name, _)| *name == self.site.cookie)
            .find_map(|(_, token)| self.open(token, accounts, Utc::now().timestamp()))
    }

    pub fn user(&self, headers: &HeaderMap, accounts: &dyn Accounts) -> Option<User> {
        if let Some(name) = self.session(headers, accounts) {
            return Some(User {
                name,
                session: true,
            });
        }
        let (name, password) = basicauth::credentials(headers)?;
        accounts.accepts(&name, &password).then_some(User {
            name,
            session: false,
        })
    }

    fn page(&self, status: StatusCode, notice: &str, name: &str, next: &str) -> Response {
        let notice = match (notice, status) {
            ("", _) => String::new(),
            (_, StatusCode::OK) => format!("<p class=\"login-note\" role=\"status\">{notice}</p>"),
            _ => format!("<p class=\"login-note bad\" role=\"alert\">{notice}</p>"),
        };
        let home = match self.site.home.as_str() {
            "" => String::new(),
            home => format!("<a href=\"{}\">홈</a>", escaped(home)),
        };
        let page = include_str!("login.html")
            .replace("[user]", &escaped(name))
            .replace("[next]", &escaped(next))
            .replace("[notice]", &notice)
            .replace("[home]", &home)
            .replace("[title]", self.site.title)
            .replace("[head]", &self.site.head);
        let headers = [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CONTENT_SECURITY_POLICY, "frame-ancestors 'none'"),
        ];
        (status, headers, page).into_response()
    }

    fn cookie(&self, headers: &HeaderMap, value: &str, age: i64) -> String {
        let name = self.site.cookie;
        let secure = if is_https(headers) { "; Secure" } else { "" };
        format!("{name}={value}; Path=/; Max-Age={age}; HttpOnly; SameSite=Lax{secure}")
    }

    async fn sign_in(&self, parts: &Parts, body: Body, accounts: &dyn Accounts) -> Response {
        if !same_origin(&parts.headers) {
            return self.page(StatusCode::FORBIDDEN, FOREIGN, "", "/");
        }
        let body = read_body(body, FORM_LIMIT, FORM_TIMEOUT).await;
        let form = body.ok().and_then(|body| form(&parts.headers, &body));
        let Some(form) = form else {
            return self.page(StatusCode::BAD_REQUEST, MISSING, "", "/");
        };
        if form.name.is_empty() || form.password.is_empty() {
            return self.page(StatusCode::BAD_REQUEST, MISSING, &form.name, &form.next);
        }
        let address = address(parts);
        let accepted = match self.attempt(&form, address.as_deref(), accounts, Instant::now()) {
            Ok(accepted) => accepted,
            Err(wait) => {
                let seconds = wait.as_secs() + 1;
                let notice = format!("로그인 시도가 많습니다. {seconds}초 뒤 다시 시도해 주세요.");
                let status = StatusCode::TOO_MANY_REQUESTS;
                let mut response = self.page(status, &notice, &form.name, &form.next);
                let headers = response.headers_mut();
                headers.insert(header::RETRY_AFTER, HeaderValue::from(seconds));
                return response;
            }
        };
        if !accepted {
            let known = accounts.password(&form.name).is_some();
            tracing::warn!(
                remote_addr = address,
                user = known.then_some(form.name.as_str()),
                user_known = known,
                site = self.site.title,
                "login failed"
            );
            return self.page(StatusCode::UNAUTHORIZED, REFUSED, &form.name, &form.next);
        }
        tracing::info!(
            remote_addr = address,
            user = form.name,
            site = self.site.title,
            "signed in"
        );
        let token = self.issue(&form.name, &form.password, Utc::now().timestamp());
        let mut response = see_other(&form.next);
        self.set_cookie(&mut response, &self.cookie(&parts.headers, &token, SESSION));
        response
    }

    fn attempt(
        &self,
        form: &Form,
        address: Option<&str>,
        accounts: &dyn Accounts,
        now: Instant,
    ) -> Result<bool, Duration> {
        let key = |kind: &str, text: &str| Key::from(Sha256::digest(format!("{kind}:{text}")));
        let account = key("account", &form.name);
        let address = address.map(|address| key("address", address));
        let mut attempts = self.attempts.lock().expect("attempts lock");
        let wait = attempts.wait(&account, now);
        let wait = address.map_or(wait, |address| wait.max(attempts.wait(&address, now)));
        if !wait.is_zero() {
            return Err(wait);
        }
        if accounts.accepts(&form.name, form.password.as_bytes()) {
            attempts.0.remove(&account);
            return Ok(true);
        }
        attempts.fail(account, ACCOUNT_FAILURES, now);
        if let Some(address) = address {
            attempts.fail(address, ADDRESS_FAILURES, now);
        }
        Ok(false)
    }

    fn set_cookie(&self, response: &mut Response, cookie: &str) {
        let mut cookie = HeaderValue::try_from(cookie).expect("ascii cookie");
        cookie.set_sensitive(true);
        response.headers_mut().insert(header::SET_COOKIE, cookie);
    }

    pub async fn handle(&self, parts: &Parts, body: Body, accounts: &dyn Accounts) -> Response {
        let logout = parts.uri.path() == LOGOUT;
        let mut response = match parts.method {
            Method::POST if !logout => self.sign_in(parts, body, accounts).await,
            Method::POST if !same_origin(&parts.headers) => {
                (StatusCode::FORBIDDEN, "A matching Origin is required\n").into_response()
            }
            Method::POST => {
                let home = &self.site.home;
                let mut response = see_other(if home.is_empty() { LOGIN } else { home });
                self.set_cookie(&mut response, &self.cookie(&parts.headers, "", 0));
                response
            }
            Method::GET | Method::HEAD if !logout => {
                let query = parts.uri.query().unwrap_or_default().as_bytes();
                let find = |name: &str| {
                    let mut pairs = form_urlencoded::parse(query);
                    pairs.find(|(key, _)| key == name).map(|(_, value)| value)
                };
                let next = local(&find("next").unwrap_or_default());
                if self.session(&parts.headers, accounts).is_some() {
                    see_other(&next)
                } else {
                    let expired = find("expired").is_some();
                    let notice = if expired { EXPIRED } else { "" };
                    self.page(StatusCode::OK, notice, "", &next)
                }
            }
            _ => {
                let allow = if logout { "POST" } else { "GET, HEAD, POST" };
                (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, allow)]).into_response()
            }
        };
        let headers = response.headers_mut();
        for (name, value) in [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (HeaderName::from_static("referrer-policy"), "same-origin"),
        ] {
            headers.insert(name, HeaderValue::from_static(value));
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Users(HashMap<&'static str, &'static str>);

    impl Accounts for Users {
        fn password(&self, name: &str) -> Option<&str> {
            self.0.get(name).copied()
        }
    }

    fn users(password: &'static str) -> Users {
        Users(HashMap::from([("alice", password), ("ben", "pw")]))
    }

    fn login(cookie: &'static str, key: Key) -> Login {
        let site = Site {
            title: "t",
            cookie,
            head: String::new(),
            home: String::new(),
        };
        Login::new(site, key)
    }

    #[test]
    fn opens_only_its_own_unexpired_tokens() {
        let (first, replica) = (login("a", [7; 32]), login("a", [7; 32]));
        let token = first.issue("alice", "pw", 1000);
        assert!(!token.contains("pw") && !token.contains("alice"));
        let open = |login: &Login, token: &str, now| login.open(token, &users("pw"), now);
        assert_eq!(open(&replica, &token, 1000), Some("alice".into()));
        assert_eq!(
            open(&first, &token, 1000 + SESSION - 1),
            Some("alice".into())
        );
        assert_eq!(open(&first, &token, 1000 + SESSION), None);
        assert_eq!(open(&login("a", [8; 32]), &token, 1000), None);
        assert_eq!(open(&login("b", [7; 32]), &token, 1000), None);
        assert_eq!(first.open(&token, &users("changed"), 1000), None);
        assert_eq!(first.open(&token, &Users(HashMap::new()), 1000), None);
        let parts: Vec<_> = token.split('.').collect();
        let ben = URL_SAFE_NO_PAD.encode("ben");
        for forged in [
            String::new(),
            "..".into(),
            format!("{}.{}", parts[0], parts[1]),
            format!("{ben}.{}.{}", parts[1], parts[2]),
            format!("{}.9{}.{}", parts[0], parts[1], parts[2]),
            format!("{}.{}.", parts[0], parts[1]),
            format!("{token}x"),
        ] {
            assert_eq!(open(&first, &forged, 1000), None, "{forged}");
        }
    }

    #[test]
    fn returns_only_to_local_paths() {
        for (target, want) in [
            ("/plants?asset=a%20b&x=1", "/plants?asset=a%20b&x=1"),
            ("/reports#x", "/reports"),
            ("", "/"),
            ("plants", "/"),
            ("https://evil.test/", "/"),
            ("//evil.test/", "/"),
            ("/\\evil.test/", "/"),
            ("/.//evil.test/", "/"),
            ("/a/..//evil.test/", "/"),
            ("/\t/evil.test/", "/"),
            ("/login?next=/x", "/"),
            ("/logout", "/"),
        ] {
            assert_eq!(local(target), want, "{target}");
        }
        assert_eq!(local(&format!("/{}", "a".repeat(NEXT_LIMIT))), "/");
    }

    #[test]
    fn slows_down_repeated_failures() {
        let (login, users, start) = (login("a", [7; 32]), users("pw"), Instant::now());
        let attempt = |name: &str, password: &str, address: &str, second: u64| {
            let form = Form {
                name: name.into(),
                password: password.into(),
                next: "/".into(),
            };
            let now = start + Duration::from_secs(second);
            login.attempt(&form, Some(address), &users, now)
        };
        for _ in 0..ACCOUNT_FAILURES {
            assert_eq!(attempt("alice", "no", "10.0.0.1", 0), Ok(false));
        }
        let wait = |seconds| Err(Duration::from_secs(seconds));
        assert_eq!(attempt("alice", "pw", "10.0.0.2", 0), wait(1));
        assert_eq!(attempt("ben", "pw", "10.0.0.1", 0), Ok(true));
        assert_eq!(attempt("alice", "no", "10.0.0.2", 1), Ok(false));
        assert_eq!(attempt("alice", "pw", "10.0.0.2", 1), wait(2));
        assert_eq!(attempt("alice", "pw", "10.0.0.2", 3), Ok(true));
        assert_eq!(attempt("alice", "no", "10.0.0.2", 3), Ok(false));
        assert_eq!(attempt("alice", "pw", "10.0.0.2", 3), Ok(true));
        for index in 0..ADDRESS_FAILURES {
            let name = format!("user-{index}");
            assert_eq!(attempt(&name, "no", "10.0.0.9", 10), Ok(false));
        }
        assert_eq!(attempt("ben", "pw", "10.0.0.9", 10), wait(1));
        assert_eq!(attempt("ben", "pw", "10.0.0.8", 10), Ok(true));
        let mut attempts = Attempts::default();
        for index in 0..MAX_KEYS + 10 {
            let mut key = [0; 32];
            key[..8].copy_from_slice(&index.to_le_bytes());
            attempts.fail(key, 1, start);
        }
        assert_eq!(attempts.0.len(), MAX_KEYS);
        for _ in 0..40 {
            attempts.fail([1; 32], 1, start);
        }
        assert_eq!(attempts.wait(&[1; 32], start), Duration::from_secs(30));
    }

    #[test]
    fn reads_the_origin_and_address_a_proxy_reports() {
        let parts = |headers: &[(&str, &str)]| {
            let mut request = http::Request::builder();
            for (name, value) in headers {
                request = request.header(*name, *value);
            }
            request.body(()).unwrap().into_parts().0
        };
        for (headers, want) in [
            (vec![("host", "a.test"), ("origin", "http://a.test")], true),
            (
                vec![("host", "a.test"), ("origin", "https://a.test")],
                false,
            ),
            (vec![("host", "a.test"), ("origin", "http://b.test")], false),
            (vec![("host", "a.test"), ("origin", "null")], false),
            (vec![("host", "a.test")], false),
            (
                vec![("host", "a.test:1"), ("origin", "http://a.test")],
                false,
            ),
            (
                vec![
                    ("host", "a.test"),
                    ("origin", "https://a.test"),
                    ("x-forwarded-proto", "https"),
                ],
                true,
            ),
            (
                vec![
                    ("host", "a.test"),
                    ("origin", "http://a.test"),
                    ("origin", "http://b.test"),
                ],
                false,
            ),
        ] {
            assert_eq!(same_origin(&parts(&headers).headers), want, "{headers:?}");
        }
        let forged = parts(&[("x-forwarded-for", "1.1.1.1, 203.0.113.7")]);
        assert_eq!(address(&forged).as_deref(), Some("203.0.113.7"));
        assert_eq!(address(&parts(&[])), None);
    }
}

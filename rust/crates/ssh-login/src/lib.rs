use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http::uri::Authority;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use http_body_util::Full;
use jammy_common::httpclient::{self, HttpClient};
use jammy_common::httpserver::{BodyError, read_body};
use tokio::time::timeout;

pub const LOGIN: &str = "/__ssh_login";
const SESSION: Duration = Duration::from_secs(30 * 60);
const MAX_SESSIONS: usize = 256;
const FORM_LIMIT: usize = 4096;
const BODY_LIMIT: usize = 1 << 20;
const BODY_TIMEOUT: Duration = Duration::from_secs(15);
const VERIFY_TIMEOUT: Duration = Duration::from_secs(6);
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(10);
const POLICY: &str = "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'";
const DROPPED: [&str; 14] = [
    "connection",
    "cookie",
    "forwarded",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
];

const MISSING: &str = "사용자 이름과 비밀번호를 입력하세요.";
const MALFORMED: &str = "사용자 이름과 비밀번호를 확인하세요.";
const UNREACHABLE: &str = "서비스에 연결할 수 없습니다.";
const REFUSED: &str = "사용자 이름 또는 비밀번호가 올바르지 않습니다.";

struct Session {
    authorization: HeaderValue,
    expires: Instant,
}

pub struct Login {
    title: &'static str,
    cookie: &'static str,
    upstream: String,
    client: HttpClient,
    sessions: Mutex<HashMap<String, Session>>,
}

pub fn origin(raw: &str) -> Result<String> {
    let authority = raw.strip_prefix("http://").unwrap_or_default();
    let valid = authority
        .parse::<Authority>()
        .is_ok_and(|parsed| !parsed.host().is_empty() && !authority.contains('@'));
    ensure!(valid, "upstream must be an HTTP origin");
    Ok(raw.to_owned())
}

fn local(host: &str) -> bool {
    let (name, port) = match host.split_once(':') {
        Some((name, port)) => (name, Some(port)),
        None => (host, None),
    };
    let valid = |port: &str| {
        let number = port.parse::<u16>();
        number.is_ok_and(|number| number > 0 && number.to_string() == port)
    };
    port.is_none_or(valid) && matches!(name, "localhost" | "127.0.0.1")
}

fn single(headers: &HeaderMap, name: HeaderName) -> Option<&str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn strip(headers: &mut HeaderMap) {
    let listed: Vec<_> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| name.trim().parse::<HeaderName>().ok())
        .collect();
    for name in listed {
        headers.remove(name);
    }
    for name in DROPPED {
        headers.remove(name);
    }
}

fn form_values(headers: &HeaderMap, body: &[u8]) -> Option<(String, String)> {
    let kind = headers.get(header::CONTENT_TYPE)?.to_str().ok()?;
    let kind = kind.split(';').next()?.trim();
    if !kind.eq_ignore_ascii_case("application/x-www-form-urlencoded") {
        return None;
    }
    let (mut user, mut password) = (None, None);
    for (name, value) in url::form_urlencoded::parse(body) {
        let slot = match &*name {
            "username" => &mut user,
            "password" => &mut password,
            _ => continue,
        };
        if slot.replace(value.into_owned()).is_some() {
            return None;
        }
    }
    Some((user?, password?))
}

impl Login {
    pub fn new(title: &'static str, cookie: &'static str, upstream: &str) -> Result<Self> {
        Ok(Self {
            title,
            cookie,
            upstream: origin(upstream)?,
            client: httpclient::new()?,
            sessions: Mutex::default(),
        })
    }

    pub fn router(self) -> Router {
        Router::new().fallback(handle).with_state(Arc::new(self))
    }

    fn form(&self, status: StatusCode, message: &str) -> Response {
        let error = if message.is_empty() {
            String::new()
        } else {
            format!("<p role=\"alert\">{message}</p>")
        };
        let page = include_str!("login.html").replace("[title]", self.title);
        let headers = [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CONTENT_SECURITY_POLICY, POLICY),
        ];
        (status, headers, page.replace("[error]", &error)).into_response()
    }

    fn token<'a>(&self, headers: &'a HeaderMap) -> Option<&'a str> {
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .find(|(name, _)| *name == self.cookie)
            .map(|(_, value)| value)
    }

    fn authorization(&self, headers: &HeaderMap) -> Option<HeaderValue> {
        let token = self.token(headers)?;
        let mut sessions = self.sessions.lock().expect("session lock");
        if sessions.get(token)?.expires <= Instant::now() {
            sessions.remove(token);
            return None;
        }
        Some(sessions[token].authorization.clone())
    }

    fn issue(&self, authorization: HeaderValue, previous: Option<&str>) -> String {
        let token = hex::encode(rand::random::<[u8; 16]>());
        let now = Instant::now();
        let mut sessions = self.sessions.lock().expect("session lock");
        if let Some(previous) = previous {
            sessions.remove(previous);
        }
        sessions.retain(|_, session| session.expires > now);
        if sessions.len() >= MAX_SESSIONS {
            let oldest = sessions.iter().min_by_key(|(_, session)| session.expires);
            if let Some(oldest) = oldest.map(|(token, _)| token.clone()) {
                sessions.remove(&oldest);
            }
        }
        let session = Session {
            authorization,
            expires: now + SESSION,
        };
        sessions.insert(token.clone(), session);
        token
    }

    async fn verify(&self, host: &str, authorization: &HeaderValue) -> Option<StatusCode> {
        let request = http::Request::get(format!("{}/", self.upstream))
            .header(header::HOST, host)
            .header(header::AUTHORIZATION, authorization)
            .body(Full::default())
            .ok()?;
        let response = timeout(VERIFY_TIMEOUT, self.client.request(request)).await;
        Some(response.ok()?.ok()?.status())
    }

    async fn sign_in(&self, host: &str, headers: &HeaderMap, body: Body) -> Response {
        let body = read_body(body, FORM_LIMIT, BODY_TIMEOUT).await;
        let values = body.ok().and_then(|body| form_values(headers, &body));
        let Some((user, password)) = values else {
            return self.form(StatusCode::BAD_REQUEST, MISSING);
        };
        if user.is_empty() || password.is_empty() || user.contains(':') {
            return self.form(StatusCode::BAD_REQUEST, MALFORMED);
        }
        let encoded = STANDARD.encode(format!("{user}:{password}"));
        let mut authorization = HeaderValue::try_from(format!("Basic {encoded}"))
            .expect("base64 is a valid header value");
        authorization.set_sensitive(true);
        match self.verify(host, &authorization).await {
            Some(StatusCode::OK) => {}
            Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) => {
                return self.form(StatusCode::UNAUTHORIZED, REFUSED);
            }
            _ => return self.form(StatusCode::BAD_GATEWAY, UNREACHABLE),
        }
        let token = self.issue(authorization, self.token(headers));
        let cookie = format!(
            "{}={token}; Path=/; Max-Age={}; HttpOnly; SameSite=Strict",
            self.cookie,
            SESSION.as_secs()
        );
        let headers = [(header::LOCATION, "/"), (header::SET_COOKIE, &cookie)];
        (StatusCode::SEE_OTHER, headers).into_response()
    }

    async fn proxy(&self, request: Request, authorization: HeaderValue) -> Response {
        let (mut parts, body) = request.into_parts();
        let home = parts.method == Method::GET && parts.uri.path() == "/";
        let body = match read_body(body, BODY_LIMIT, BODY_TIMEOUT).await {
            Ok(body) => body,
            Err(BodyError::TooLarge) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
            Err(BodyError::Interrupted) => return StatusCode::BAD_REQUEST.into_response(),
        };
        let unavailable = || (StatusCode::BAD_GATEWAY, "Upstream unavailable\n").into_response();
        let target = parts.uri.path_and_query().map_or("/", |path| path.as_str());
        let Ok(uri) = format!("{}{target}", self.upstream).parse() else {
            return unavailable();
        };
        strip(&mut parts.headers);
        parts.headers.insert(header::AUTHORIZATION, authorization);
        parts.uri = uri;
        let request = http::Request::from_parts(parts, Full::<Bytes>::new(body));
        let answer = timeout(UPSTREAM_TIMEOUT, self.client.request(request)).await;
        let Ok(Ok(answer)) = answer else {
            return unavailable();
        };
        if home && answer.status() == StatusCode::UNAUTHORIZED {
            return (StatusCode::SEE_OTHER, [(header::LOCATION, LOGIN)]).into_response();
        }
        let mut response = answer.map(Body::new);
        strip(response.headers_mut());
        response.headers_mut().remove(header::SET_COOKIE);
        response.headers_mut().remove(header::WWW_AUTHENTICATE);
        response
    }

    async fn respond(&self, request: Request) -> Response {
        let host = single(request.headers(), header::HOST).unwrap_or_default();
        if !local(host) || request.uri().authority().is_some() {
            return (StatusCode::BAD_REQUEST, "Invalid Host\n").into_response();
        }
        let safe = matches!(*request.method(), Method::GET | Method::HEAD);
        let origin = single(request.headers(), header::ORIGIN).unwrap_or_default();
        if !safe && origin.strip_prefix("http://") != Some(host) {
            let message = "A matching Origin is required\n";
            return (StatusCode::FORBIDDEN, message).into_response();
        }
        let path = request.uri().path();
        if path == LOGIN {
            if safe {
                return self.form(StatusCode::OK, "");
            }
            if request.method() != Method::POST {
                let allow = [(header::ALLOW, "GET, HEAD, POST")];
                return (StatusCode::METHOD_NOT_ALLOWED, allow).into_response();
            }
            let host = host.to_owned();
            let (parts, body) = request.into_parts();
            return self.sign_in(&host, &parts.headers, body).await;
        }
        match self.authorization(request.headers()) {
            Some(authorization) => self.proxy(request, authorization).await,
            None if safe && path == "/" => self.form(StatusCode::OK, ""),
            None => (StatusCode::UNAUTHORIZED, "Sign in at /\n").into_response(),
        }
    }
}

async fn handle(State(login): State<Arc<Login>>, request: Request) -> Response {
    let mut response = login.respond(request).await;
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_local_hosts_and_plain_origins() {
        for host in [
            "localhost",
            "127.0.0.1",
            "localhost:18081",
            "127.0.0.1:65535",
        ] {
            assert!(local(host), "{host}");
        }
        for host in [
            "",
            "example.test",
            "localhost:0",
            "localhost:080",
            "localhost:",
            "[::1]:80",
            "localhost:65536",
        ] {
            assert!(!local(host), "{host}");
        }
        assert!(origin("http://10.0.0.1:30080").is_ok());
        for raw in [
            "",
            "https://a",
            "http://",
            "http://a/",
            "http://u@a",
            "http://a?x",
            "a:80",
        ] {
            assert!(origin(raw).is_err(), "{raw}");
        }
    }

    #[test]
    fn keeps_a_bounded_number_of_sessions() {
        let login = Login::new("t", "c", "http://a").unwrap();
        let value = HeaderValue::from_static("Basic x");
        let first = login.issue(value.clone(), None);
        let cookie = format!("other=1; c={first}");
        let headers = HeaderMap::from_iter([(header::COOKIE, cookie.parse().unwrap())]);
        assert!(login.authorization(&headers).is_some());
        let expire = |token: &str| {
            let mut sessions = login.sessions.lock().unwrap();
            sessions.get_mut(token).unwrap().expires = Instant::now();
        };
        expire(&first);
        assert!(login.authorization(&headers).is_none());
        let first = login.issue(value.clone(), None);
        let second = login.issue(value.clone(), Some(&first));
        assert_eq!(login.sessions.lock().unwrap().len(), 1);
        for _ in 0..MAX_SESSIONS {
            login.issue(value.clone(), None);
        }
        let sessions = login.sessions.lock().unwrap();
        assert_eq!(sessions.len(), MAX_SESSIONS);
        assert!(!sessions.contains_key(&second));
    }
}

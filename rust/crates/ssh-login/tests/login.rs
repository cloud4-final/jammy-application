use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::response::{IntoResponse, Response};
use http::{HeaderMap, StatusCode, header};
use ssh_login::{LOGIN, Login};
use tower::ServiceExt;

const HOST: &str = "localhost:18081";
const ORIGIN: &str = "http://localhost:18081";
const BASIC: &str = "Basic b3BlcmF0b3I6dGVzdC1wYXNzd29yZA==";

async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await });
    format!("http://{address}")
}

struct Browser<'a> {
    router: &'a Router,
    host: &'a str,
    origin: &'a str,
    cookie: &'a str,
}

impl Browser<'_> {
    async fn send(&self, method: &str, path: &str, body: &str) -> Response {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, self.host)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
        for (name, value) in [(header::ORIGIN, self.origin), (header::COOKIE, self.cookie)] {
            if !value.is_empty() {
                request = request.header(name, value);
            }
        }
        let request = request.body(Body::from(body.to_owned())).unwrap();
        self.router.clone().oneshot(request).await.unwrap()
    }

    async fn status(&self, method: &str, path: &str) -> u16 {
        self.send(method, path, "").await.status().as_u16()
    }
}

fn text<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .map_or("", |value| value.to_str().unwrap())
}

#[tokio::test]
async fn signs_in_and_proxies() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let upstream = Router::new().fallback(move |request: Request| async move {
        seen.fetch_add(1, SeqCst);
        let headers = request.headers();
        if text(headers, "authorization") != BASIC || request.uri().path() == "/expired" {
            let challenge = [(header::WWW_AUTHENTICATE, "Basic")];
            return (StatusCode::UNAUTHORIZED, challenge).into_response();
        }
        assert_eq!((text(headers, "cookie"), text(headers, "host")), ("", HOST));
        assert!(!headers.contains_key("x-forwarded-for"));
        let body = format!("{} {}", request.method(), request.uri());
        ([(header::SET_COOKIE, "leak=1")], body).into_response()
    });
    let upstream = serve(upstream).await;
    let router = Login::new("Dashboard", "dashboard_session", &upstream)
        .unwrap()
        .router();
    let portal = Login::new("Portal", "portal_session", &upstream)
        .unwrap()
        .router();
    let anonymous = Browser {
        router: &router,
        host: HOST,
        origin: ORIGIN,
        cookie: "",
    };

    let form = anonymous.send("GET", "/", "").await;
    assert_eq!(form.status(), 200);
    assert_eq!(text(form.headers(), "cache-control"), "private, no-store");
    assert!(text(form.headers(), "content-security-policy").contains("default-src 'none'"));
    let page = to_bytes(form.into_body(), 1 << 16).await.unwrap();
    let page = String::from_utf8(page.to_vec()).unwrap();
    assert!(page.contains("<title>Dashboard 로그인</title>"));
    assert!(!page.contains("[title]") && !page.contains("[error]"));
    assert!(page.contains(r#"type="password""#) && page.contains(r#"method="post""#));
    let valid = "username=operator&password=test-password";
    let foreign = Browser {
        host: "example.test",
        ..anonymous
    };
    assert_eq!(foreign.status("GET", "/").await, 400);
    assert_eq!(
        anonymous.status("GET", "http://localhost:18081/").await,
        400
    );
    assert_eq!(anonymous.status("GET", "/api/overview").await, 401);
    let detached = Browser {
        origin: "",
        ..anonymous
    };
    assert_eq!(detached.send("POST", LOGIN, valid).await.status(), 403);
    assert_eq!(anonymous.status("DELETE", LOGIN).await, 405);
    for body in [
        "",
        "username=a",
        "username=a&username=b&password=c",
        "username=a%3Ab&password=c",
        &"x".repeat(5000),
    ] {
        assert_eq!(anonymous.send("POST", LOGIN, body).await.status(), 400);
    }
    assert_eq!(calls.load(SeqCst), 0);

    let refused = anonymous
        .send("POST", LOGIN, "username=tenant&password=x")
        .await;
    assert_eq!(refused.status(), 401);
    assert_eq!(text(refused.headers(), "www-authenticate"), "");
    assert_eq!(text(refused.headers(), "set-cookie"), "");
    let accepted = anonymous.send("POST", LOGIN, valid).await;
    assert_eq!(accepted.status(), 303);
    assert_eq!(text(accepted.headers(), "location"), "/");
    let cookie = text(accepted.headers(), "set-cookie");
    let (token, attributes) = cookie.split_once(';').unwrap();
    assert!(
        token.starts_with("dashboard_session=") && token.len() == 50,
        "{token}"
    );
    assert_eq!(
        attributes,
        " Path=/; Max-Age=1800; HttpOnly; SameSite=Strict"
    );

    let user = Browser {
        cookie: token,
        ..anonymous
    };
    let answer = user.send("POST", "/api/overview?a=%20b", "x=1").await;
    assert_eq!(answer.status(), 200);
    assert_eq!(text(answer.headers(), "set-cookie"), "");
    let body = to_bytes(answer.into_body(), 1024).await.unwrap();
    assert_eq!(body, "POST /api/overview?a=%20b");
    assert_eq!(user.status("GET", "/").await, 200);
    let expired = user.send("GET", "/expired", "").await;
    assert_eq!(
        (
            expired.status().as_u16(),
            text(expired.headers(), "www-authenticate")
        ),
        (401, "")
    );
    let crossed = Browser {
        origin: "http://localhost:18082",
        ..user
    };
    assert_eq!(crossed.status("POST", "/api/overview").await, 403);
    let other = Browser {
        router: &portal,
        ..user
    };
    assert_eq!(other.status("GET", "/api/overview").await, 401);
}

#[tokio::test]
async fn redirecting_or_missing_upstream_creates_no_session() {
    let redirect = [(header::LOCATION, "/public")];
    let redirecting = serve(Router::new().fallback((StatusCode::FOUND, redirect))).await;
    for upstream in [&*redirecting, "http://127.0.0.1:1"] {
        let router = Login::new("Portal", "portal_session", upstream)
            .unwrap()
            .router();
        let browser = Browser {
            router: &router,
            host: HOST,
            origin: ORIGIN,
            cookie: "",
        };
        let answer = browser
            .send("POST", LOGIN, "username=test&password=test")
            .await;
        assert_eq!(answer.status(), 502);
        assert_eq!(text(answer.headers(), "set-cookie"), "");
    }
}

#[test]
fn listens_on_configured_addresses() {
    let mut process = Command::new(env!("CARGO_BIN_EXE_ssh-login"))
        .args([
            "-dashboard",
            "http://a",
            "-portal=http://b",
            "-portal-addr",
            "127.0.0.1:0",
        ])
        .env("SSH_LOGIN_DASHBOARD_ADDR", "127.0.0.1:0")
        .env("SSH_LOGIN_PORTAL_ADDR", "invalid")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(process.stdout.take().unwrap()).lines();
    for _ in 0..2 {
        let line = lines.next().unwrap().unwrap();
        assert!(line.starts_with("listening on http://127.0.0.1:"), "{line}");
    }
    process.kill().unwrap();
    process.wait().unwrap();
    let code = |arguments: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_ssh-login"))
            .args(arguments)
            .output();
        output.unwrap().status.code()
    };
    assert_eq!(code(&["-other", "x"]), Some(2));
    assert_eq!(
        code(&["-dashboard", "https://a", "-portal", "http://b"]),
        Some(1)
    );
    assert_eq!(code(&["-h"]), Some(0));
}

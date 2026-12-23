use axum::body::Body;
use axum::response::Response;
use http::{HeaderValue, StatusCode, header};
use serde::Serialize;

#[derive(Serialize)]
struct Problem<'a> {
    r#type: String,
    title: &'a str,
    status: u16,
    detail: &'a str,
}

pub fn go_json<T: Serialize>(value: &T) -> String {
    let text = serde_json::to_string(value).expect("serializable value");
    let mut escaped = String::with_capacity(text.len() + 1);
    for char in text.chars() {
        match char {
            '<' => escaped.push_str("\\u003c"),
            '>' => escaped.push_str("\\u003e"),
            '&' => escaped.push_str("\\u0026"),
            '\u{2028}' => escaped.push_str("\\u2028"),
            '\u{2029}' => escaped.push_str("\\u2029"),
            _ => escaped.push(char),
        }
    }
    escaped
}

pub fn body(code: &str, title: &str, status: u16, detail: &str) -> String {
    go_json(&Problem {
        r#type: format!("https://jammy.dev/problems/{code}"),
        title,
        status,
        detail,
    })
}

pub fn response(status: StatusCode, code: &str, title: &str, detail: &str) -> Response {
    let mut response = Response::new(Body::from(
        body(code, title, status.as_u16(), detail) + "\n",
    ));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/problem+json"),
    );
    response
}

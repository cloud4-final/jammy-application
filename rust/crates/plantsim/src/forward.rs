use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::response::Response;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header};
use http_body_util::Full;
use jammy_common::httpclient::HttpClient;

pub const FORWARDED: &str = "x-plantsim-forwarded";
const HOP_BY_HOP: [header::HeaderName; 7] = [
    header::CONNECTION,
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
];

pub struct Leader {
    pub client: HttpClient,
    pub identity: String,
    pub holder: Arc<Mutex<String>>,
}

fn strip(headers: &mut HeaderMap) {
    for name in HOP_BY_HOP {
        headers.remove(name);
    }
    headers.remove("keep-alive");
}

impl Leader {
    pub fn address(&self) -> Option<String> {
        let holder = self.holder.lock().expect("leader lock");
        let (_, address) = holder.split_once('@')?;
        (*holder != self.identity && !address.is_empty()).then(|| address.to_owned())
    }

    pub async fn send(&self, address: &str, mut headers: HeaderMap, body: Bytes) -> Response {
        strip(&mut headers);
        headers.remove(header::HOST);
        headers.insert(FORWARDED, HeaderValue::from_static("1"));
        let uri = format!("http://{address}{}", crate::simulator::ROUTE);
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::BAD_GATEWAY;
        let Ok(mut request) = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .body(Full::new(body))
        else {
            return response;
        };
        *request.headers_mut() = headers;
        match self.client.request(request).await {
            Ok(answer) => {
                let mut answer = answer.map(Body::new);
                strip(answer.headers_mut());
                answer
            }
            Err(error) => {
                tracing::warn!(address, error = %error, "plantsim forward failed");
                response
            }
        }
    }
}

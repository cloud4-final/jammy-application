use std::time::Duration;

use anyhow::{Result, anyhow, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{Request, StatusCode, header};
use http_body_util::{BodyExt, Full, Limited};
use jammy_common::httpclient::{self, HttpClient};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::settings::LineageSettings;

const MAX_RESPONSE: usize = 512 * 1024;
const PREFIX: &str = "jammy_settlement_lineage.";

pub(crate) struct Catalog {
    client: HttpClient,
    settings: LineageSettings,
    in_flight: Semaphore,
}

#[derive(Serialize)]
pub(crate) struct Lineage {
    settlement_id: String,
    source_seals: Vec<String>,
}

fn lower_hex(text: &str, length: usize) -> bool {
    text.len() == length
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

pub(crate) fn settlement_digest(text: &str) -> Option<&str> {
    text.strip_prefix("sha256:")
        .filter(|digest| lower_hex(digest, 64))
}

fn sources(value: &Value, root: &str) -> Result<Vec<String>> {
    ensure!(
        value["root"] == root,
        "catalog returned a different settlement"
    );
    let upstream = value["upstream"]
        .as_array()
        .ok_or_else(|| anyhow!("missing upstream edges"))?;
    ensure!(
        !upstream.is_empty() && upstream.len() <= 256,
        "unexpected upstream edge count"
    );
    let mut seals = Vec::with_capacity(upstream.len());
    for edge in upstream {
        ensure!(
            edge["source"] == "OpenLineage" && edge["toFQN"] == root,
            "unexpected upstream evidence"
        );
        let seal = edge["fromFQN"]
            .as_str()
            .and_then(|text| text.strip_prefix(PREFIX)?.strip_prefix("seal_"))
            .filter(|id| lower_hex(id, 32))
            .ok_or_else(|| anyhow!("invalid source seal"))?;
        seals.push(seal.to_owned());
    }
    seals.sort_unstable();
    seals.dedup();
    ensure!(seals.len() == upstream.len(), "duplicate source seals");
    Ok(seals)
}

impl Catalog {
    pub(crate) fn new(settings: LineageSettings) -> Result<Self> {
        Ok(Self {
            client: httpclient::new()?,
            settings,
            in_flight: Semaphore::new(4),
        })
    }

    async fn post(&self, path: &str, data: Value, token: Option<&str>) -> Result<Value> {
        let mut request = Request::post(format!("{}{path}", self.settings.origin))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "application/json, text/event-stream");
        if let Some(token) = token {
            request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let response = self
            .client
            .request(request.body(Full::new(Bytes::from(serde_json::to_vec(&data)?)))?)
            .await?;
        ensure!(
            response.status() == StatusCode::OK,
            "catalog request failed"
        );
        let body = Limited::new(response.into_body(), MAX_RESPONSE)
            .collect()
            .await
            .map_err(|_| anyhow!("catalog response exceeded the limit or was incomplete"))?
            .to_bytes();
        Ok(serde_json::from_slice(&body)?)
    }

    pub(crate) async fn lookup(&self, id: &str) -> Result<Lineage> {
        let digest = settlement_digest(id).ok_or_else(|| anyhow!("invalid settlement ID"))?;
        let _permit = self
            .in_flight
            .try_acquire()
            .map_err(|_| anyhow!("catalog is busy"))?;
        tokio::time::timeout(Duration::from_secs(5), async {
            let secret = tokio::fs::read_to_string(&self.settings.password_file).await?;
            ensure!(!secret.trim().is_empty() && secret.len() <= 1024, "invalid catalog password file");
            let login = self.post("/api/v1/users/login", json!({
                "email": self.settings.email,
                "password": STANDARD.encode(secret.trim()),
            }), None).await?;
            let token = login["accessToken"].as_str().ok_or_else(|| anyhow!("catalog authentication failed"))?;
            let root = format!("{PREFIX}settlement_{digest}");
            let response = self.post("/mcp", json!({
                "jsonrpc":"2.0", "id":1, "method":"tools/call", "params": {
                    "name":"get_entity_lineage", "arguments":{
                        "entityType":"container", "fqn":root, "upstreamDepth":1, "downstreamDepth":0,
                    },
                },
            }), Some(token)).await?;
            let result = &response["result"];
            ensure!(response["id"] == 1 && result["isError"] != true, "catalog lookup failed");
            let body = result["content"][0]["text"].as_str().ok_or_else(|| anyhow!("missing catalog evidence"))?;
            let source_seals = sources(&serde_json::from_str(body)?, &root)?;
            Ok(Lineage { settlement_id: id.to_owned(), source_seals })
        }).await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_settlement_ids() {
        assert!(settlement_digest(&format!("sha256:{}", "a".repeat(64))).is_some());
        assert!(settlement_digest(&format!("sha256:{}?path=/mcp", "a".repeat(64))).is_none());
        assert!(settlement_digest(&format!("sha256:{}", "A".repeat(64))).is_none());
    }

    #[test]
    fn rejects_edges_outside_requested_settlement() {
        let root = format!("{PREFIX}settlement_{}", "a".repeat(64));
        let mut graph = json!({"root":root,"upstream":[{
            "source":"OpenLineage","toFQN":root,"fromFQN":format!("{PREFIX}seal_{}", "b".repeat(32)),
        }]});
        assert_eq!(sources(&graph, &root).unwrap(), ["b".repeat(32)]);
        graph["upstream"][0]["toFQN"] = json!("other");
        assert!(sources(&graph, &root).is_err());
    }

    #[tokio::test]
    async fn calls_only_the_read_only_lineage_tool() {
        use axum::{Json, Router, http::HeaderMap, routing::post};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let root = format!("{PREFIX}settlement_{}", "a".repeat(64));
        let server_root = root.clone();
        let app = Router::new()
            .route("/api/v1/users/login", post(|Json(input): Json<Value>| async move {
                assert_eq!(input["email"], "read-only@jammy.invalid");
                assert_eq!(input["password"], STANDARD.encode("fixture-only"));
                Json(json!({"accessToken":"fixture-token"}))
            }))
            .route("/mcp", post(move |headers: HeaderMap, Json(input): Json<Value>| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-token");
                assert_eq!(input["method"], "tools/call");
                assert_eq!(input["params"]["name"], "get_entity_lineage");
                assert_eq!(input["params"]["arguments"]["fqn"], server_root);
                let graph = json!({"root":server_root,"upstream":[{
                    "source":"OpenLineage","toFQN":server_root,"fromFQN":format!("{PREFIX}seal_{}", "b".repeat(32)),
                }]});
                Json(json!({"jsonrpc":"2.0","id":1,"result":{"content":[{"text":graph.to_string()}]}}))
            }));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let password = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(password.path(), "fixture-only\n").unwrap();
        let catalog = Catalog::new(LineageSettings {
            origin,
            email: "read-only@jammy.invalid".to_owned(),
            password_file: password.path().to_str().unwrap().to_owned(),
        })
        .unwrap();
        let view = catalog
            .lookup(&format!("sha256:{}", "a".repeat(64)))
            .await
            .unwrap();
        assert_eq!(view.source_seals, ["b".repeat(32)]);
        server.abort();
    }

    #[tokio::test]
    #[ignore = "requires a private path to the operating OpenMetadata catalog"]
    async fn reads_operating_settlement_evidence() {
        let catalog = Catalog::new(LineageSettings {
            origin: std::env::var("DASHBOARD_OPENMETADATA_ORIGIN").unwrap(),
            email: std::env::var("DASHBOARD_OPENMETADATA_EMAIL").unwrap(),
            password_file: std::env::var("DASHBOARD_OPENMETADATA_PASSWORD_FILE").unwrap(),
        })
        .unwrap();
        let id = std::env::var("DASHBOARD_LINEAGE_VERIFY_ID").unwrap();
        let view = catalog.lookup(&id).await.unwrap();
        assert_eq!(view.settlement_id, id);
        assert!(!view.source_seals.is_empty());
        println!(
            "Verified {} operating source seals",
            view.source_seals.len()
        );
    }
}

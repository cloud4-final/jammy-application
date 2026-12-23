use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use chrono::Utc;
use hmac::{Hmac, Mac};
use http::HeaderMap;
use sha2::{Digest, Sha256};

use crate::config::lookup;

#[derive(Clone, Debug)]
pub struct Headers {
    pub key_id: String,
    pub timestamp: String,
    pub signature: String,
}

impl Default for Headers {
    fn default() -> Self {
        Self {
            key_id: "X-Jammy-Key-Id".into(),
            timestamp: "X-Jammy-Timestamp".into(),
            signature: "X-Jammy-Signature".into(),
        }
    }
}

pub const REPLAY_RECEIVED_AT_HEADER: &str = "X-Jammy-Replay-Received-At-Ms";
pub const REPLAY_KEY_ID: &str = "replay";

pub fn replay_headers() -> Headers {
    Headers {
        key_id: "X-Jammy-Replay-Key-Id".into(),
        timestamp: "X-Jammy-Replay-Timestamp".into(),
        signature: "X-Jammy-Replay-Signature".into(),
    }
}

#[derive(Clone)]
pub struct Auth {
    keys: Arc<HashMap<String, Vec<u8>>>,
    max_skew: i64,
    headers: Headers,
}

pub struct Signed {
    pub key_id: String,
    secret: Vec<u8>,
    timestamp: i64,
    signature: String,
}

impl Auth {
    pub fn new(keys: HashMap<String, Vec<u8>>, max_skew: i64) -> Self {
        Self {
            keys: Arc::new(keys),
            max_skew,
            headers: Headers::default(),
        }
    }

    pub fn with_headers(mut self, headers: Headers) -> Self {
        self.headers = headers;
        self
    }

    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    pub fn load(path: &str, max_skew: i64) -> Result<Self> {
        let keys = std::fs::read(path)
            .ok()
            .and_then(|data| serde_json::from_slice::<HashMap<String, String>>(&data).ok())
            .filter(|keys| {
                !keys.is_empty()
                    && keys
                        .iter()
                        .all(|(id, key)| !id.is_empty() && !key.is_empty())
            })
            .ok_or_else(|| anyhow!("invalid HMAC_KEYS_FILE"))?;
        Ok(Self::new(
            keys.into_iter()
                .map(|(id, key)| (id, key.into_bytes()))
                .collect(),
            max_skew,
        ))
    }

    pub fn from_env() -> Result<Self> {
        let path = lookup("HMAC_KEYS_FILE", "")?;
        if path.is_empty() {
            bail!("HMAC_KEYS_FILE is required");
        }
        let max_skew = match lookup("HMAC_MAX_SKEW_SECONDS", "300")?.parse::<i64>() {
            Ok(value) if value >= 1 => value,
            _ => bail!("invalid HMAC_MAX_SKEW_SECONDS"),
        };
        let auth = Self::load(&path, max_skew)?;
        let defaults = Headers::default();
        let name = |setting: &str, fallback: &str| -> Result<String> {
            let value = lookup(setting, fallback)?.trim().to_owned();
            if value.is_empty() {
                bail!("invalid {setting}: must not be empty");
            }
            Ok(value)
        };
        Ok(auth.with_headers(Headers {
            key_id: name("HMAC_KEY_ID_HEADER", &defaults.key_id)?,
            timestamp: name("HMAC_TIMESTAMP_HEADER", &defaults.timestamp)?,
            signature: name("HMAC_SIGNATURE_HEADER", &defaults.signature)?,
        }))
    }

    pub fn validate_headers(&self, headers: &HeaderMap) -> Result<Signed, &'static str> {
        let get = |name: &str| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
        };
        self.validate(
            get(&self.headers.key_id),
            get(&self.headers.timestamp),
            get(&self.headers.signature),
            self.max_skew,
            Utc::now().timestamp(),
        )
    }

    pub fn validate_queued(
        &self,
        key_id: &str,
        timestamp: &str,
        signature: &str,
        max_age: i64,
    ) -> Result<Signed, &'static str> {
        self.validate(
            key_id,
            timestamp,
            signature,
            max_age + self.max_skew,
            Utc::now().timestamp(),
        )
    }

    fn validate(
        &self,
        key_id: &str,
        timestamp: &str,
        signature: &str,
        max_past: i64,
        now: i64,
    ) -> Result<Signed, &'static str> {
        let hex = |b: u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
        if key_id.is_empty()
            || timestamp.is_empty()
            || !timestamp.bytes().all(|b| b.is_ascii_digit())
            || signature.len() != 64
            || !signature.bytes().all(hex)
        {
            return Err("bad_signature");
        }
        let secret = self.keys.get(key_id).ok_or("unknown_key")?;
        let timestamp = timestamp.parse::<i64>().map_err(|_| "bad_signature")?;
        let age = i128::from(now) - i128::from(timestamp);
        if age > i128::from(max_past) || -age > i128::from(self.max_skew) {
            return Err("stale_timestamp");
        }
        Ok(Signed {
            key_id: key_id.to_owned(),
            secret: secret.clone(),
            timestamp,
            signature: signature.to_owned(),
        })
    }
}

fn mac(
    secret: &[u8],
    timestamp: i64,
    method: &str,
    path: &str,
    body: &[u8],
    suffix: &str,
) -> Hmac<Sha256> {
    let digest = hex::encode(Sha256::digest(body));
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(format!("{timestamp}\n{method}\n{path}\n{digest}{suffix}").as_bytes());
    mac
}

pub fn sign(secret: &[u8], timestamp: i64, method: &str, path: &str, body: &[u8]) -> String {
    hex::encode(
        mac(secret, timestamp, method, path, body, "")
            .finalize()
            .into_bytes(),
    )
}

pub fn sign_replay(
    secret: &[u8],
    timestamp: i64,
    method: &str,
    path: &str,
    body: &[u8],
    received_at_ms: i64,
) -> String {
    let suffix = format!("\n{received_at_ms}");
    hex::encode(
        mac(secret, timestamp, method, path, body, &suffix)
            .finalize()
            .into_bytes(),
    )
}

impl Signed {
    fn matches(&self, expected: Hmac<Sha256>) -> bool {
        hex::decode(&self.signature)
            .is_ok_and(|signature| expected.verify_slice(&signature).is_ok())
    }

    pub fn verify(&self, method: &str, path: &str, body: &[u8]) -> bool {
        self.matches(mac(&self.secret, self.timestamp, method, path, body, ""))
    }

    pub fn verify_replay(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        received_at_ms: i64,
    ) -> bool {
        let suffix = format!("\n{received_at_ms}");
        self.matches(mac(
            &self.secret,
            self.timestamp,
            method,
            path,
            body,
            &suffix,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_matches_cases() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../../contracts/testdata/hmac_cases.json"
        ))
        .unwrap();
        assert!(!cases.is_empty());
        for case in cases {
            let text = |name: &str| case[name].as_str().unwrap();
            let actual = sign(
                text("secret").as_bytes(),
                case["timestamp"].as_i64().unwrap(),
                text("method"),
                text("path"),
                text("body").as_bytes(),
            );
            assert_eq!(actual, text("expected_signature"));
        }
    }

    #[test]
    fn validates_age_and_binds_received_time() {
        let auth = Auth::new(HashMap::from([("k".into(), b"s".to_vec())]), 300);
        let signature = sign_replay(b"s", 1000, "POST", "/v1/batches", b"x", 7);
        let check =
            |key: &str, ts: &str, sig: &str, now: i64| auth.validate(key, ts, sig, 300, now).err();
        assert_eq!(check("k", "1000", &signature, 1300), None);
        assert_eq!(
            check("k", "1000", &signature, 1301),
            Some("stale_timestamp")
        );
        assert_eq!(check("k", "1000", &signature, 699), Some("stale_timestamp"));
        assert_eq!(
            check("other", "1000", &signature, 1000),
            Some("unknown_key")
        );
        assert_eq!(check("", "1000", &signature, 1000), Some("bad_signature"));
        assert_eq!(check("k", "+1000", &signature, 1000), Some("bad_signature"));
        assert_eq!(
            check("k", "1000", &signature.to_uppercase(), 1000),
            Some("bad_signature")
        );
        let signed = auth.validate("k", "1000", &signature, 300, 1000).unwrap();
        assert!(signed.verify_replay("POST", "/v1/batches", b"x", 7));
        assert!(!signed.verify_replay("POST", "/v1/batches", b"x", 8));
        assert!(!signed.verify("POST", "/v1/batches", b"x"));
    }
}

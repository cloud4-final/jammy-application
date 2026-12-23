use std::process::Command;

const JETSTREAM: [(&str, &str); 4] = [
    ("SITE_ID", "test"),
    ("PIPELINE_MODE", "jetstream"),
    ("NATS_URL", "nats://localhost"),
    ("INGEST_STREAM", "raw-a1"),
];
const DATABASE: [(&str, &str); 3] = [
    ("SITE_ID", "test"),
    ("PIPELINE_MODE", "direct-db"),
    ("DATABASE_URL", "postgresql://localhost/test"),
];

fn failure(base: &[(&str, &str)], change: &[(&str, &str)]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_ingest"))
        .env_clear()
        .env("INSTANCE_ID", "one")
        .envs(base.iter().copied())
        .envs(change.iter().copied())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{change:?}");
    String::from_utf8(output.stderr).unwrap().trim().to_owned()
}

#[test]
fn rejects_invalid_environment() {
    for (name, value) in [
        ("INGEST_STREAM", "raw.*"),
        ("JS_REPLICAS", "0"),
        ("JS_REPLICAS", "6"),
        ("QUARANTINE_REPLICAS", "abc"),
        ("INGEST_MAX_INFLIGHT", "0"),
        ("INGEST_REPLAY_KEYS_FILE", "/missing"),
    ] {
        assert_eq!(
            failure(&JETSTREAM, &[(name, value)]),
            format!("invalid {name}")
        );
    }
    for (name, value) in [
        ("JS_RETENTION", "workqueue"),
        ("JS_DISCARD", "drop"),
        ("NATS_URL", ""),
        ("NATS_URL", "http://localhost"),
        ("INGEST_INFLIGHT_BYTES", "1MiB"),
        ("PUBLISH_RETRY_TOTAL", "0s"),
        ("QUARANTINE_MAX_AGE", "0h"),
        ("QUARANTINE_MAX_BYTES", "0"),
        ("JS_MAX_BYTES", "0"),
    ] {
        let error = failure(&JETSTREAM, &[(name, value)]);
        assert!(error.contains(name), "{name}={value}: {error}");
    }
    for (name, value) in [
        ("HTTP_PORT", "0"),
        ("ADMIN_PORT", "0"),
        ("INGEST_MAX_BODY_BYTES", "0"),
        ("INGEST_MAX_DECOMPRESSED_BYTES", "0"),
        ("DATABASE_URL", ""),
        ("DATABASE_URL", "://bad-url"),
        ("DB_POOL_MAX", "0"),
    ] {
        let error = failure(&DATABASE, &[(name, value)]);
        assert!(error.contains(name), "{name}={value}: {error}");
    }
    assert_eq!(failure(&[("SITE_ID", "ci")], &[]), "NATS_URL is required");
}

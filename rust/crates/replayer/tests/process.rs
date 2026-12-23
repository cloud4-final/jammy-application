use std::process::{Command, Output};

fn run(arguments: &[&str], variables: &[(&str, &str)]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_replayer"))
        .args(arguments)
        .env_clear()
        .envs(variables.iter().copied())
        .output()
        .unwrap()
}

#[test]
fn validates_settings_before_starting() {
    let directory = tempfile::tempdir().unwrap();
    let write = |name: &str, text: &str| {
        let path = directory.path().join(name);
        std::fs::write(&path, text).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let keys = write("keys.json", r#"{"replay":"s3cret"}"#);
    let other = write("other.json", r#"{"other":"x"}"#);
    let base = [
        ("SITE_ID", "site-b"),
        ("INSTANCE_ID", "test"),
        ("ADMIN_PORT", "39471"),
        ("REPLAY_TARGETS", "http://10.0.0.1:31801/,https://b"),
        ("REPLAY_KEYS_FILE", &keys),
        ("REPLAY_LEASE_HOLDER", "site-a"),
        ("LEASE_TABLE", "jammy-lease"),
        ("NATS_URL", "nats://127.0.0.1:1"),
        ("DYNAMODB_ENDPOINT", "http://127.0.0.1:1"),
        ("AWS_REGION", "ap-northeast-2"),
        ("AWS_ACCESS_KEY_ID", "x"),
        ("AWS_SECRET_ACCESS_KEY", "x"),
    ];
    let with = |changes: &[(&'static str, &str)]| {
        let output = run(&[], &[&base[..], changes].concat());
        assert_eq!(output.status.code(), Some(1));
        let text = [output.stdout, output.stderr].concat();
        String::from_utf8(text).unwrap()
    };
    let started = with(&[]);
    assert!(started.contains("replayer started"), "{started}");
    assert!(started.contains(r#""rate_per_second":5"#), "{started}");
    assert!(started.contains("lease check failed"), "{started}");
    for target in [
        "10.0.0.1:1",
        "http://a:1/v1",
        "http://a?x=1",
        "ftp://a",
        "http://",
        "http://u@a",
    ] {
        let text = with(&[("REPLAY_TARGETS", target)]);
        assert!(
            text.starts_with("invalid REPLAY_TARGETS"),
            "{target}: {text}"
        );
    }
    for (name, value, message) in [
        (
            "REPLAY_LEASE_HOLDER",
            "",
            "REPLAY_LEASE_HOLDER is required\n",
        ),
        (
            "REPLAY_RATE_PER_SECOND",
            "0",
            "invalid REPLAY_RATE_PER_SECOND\n",
        ),
        ("REPLAY_KEYS_FILE", &other, "invalid REPLAY_KEYS_FILE:"),
        ("REPLAY_SELECTION_FILE", &other, "selected replay requires"),
    ] {
        let text = with(&[(name, value)]);
        assert!(text.starts_with(message), "{name}: {text}");
    }
}

#[test]
fn commands_report_missing_input() {
    let output = run(&["selected"], &[]);
    let text = String::from_utf8(output.stderr).unwrap();
    assert_eq!(text, "selected replay requires REPLAY_SELECTION_FILE\n");
    let output = run(&["reconcile"], &[]);
    let text = String::from_utf8(output.stderr).unwrap();
    assert_eq!(text, "reconcile: -parquet-dir is required\n");
    assert_eq!(output.status.code(), Some(1));
}

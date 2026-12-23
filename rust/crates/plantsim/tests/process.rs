use std::process::Command;

fn refused(variables: &[(&str, &str)]) -> String {
    let base = [("SITE_ID", "site-a"), ("INSTANCE_ID", "plantsim-1")];
    let output = Command::new(env!("CARGO_BIN_EXE_plantsim"))
        .env_clear()
        .envs(base)
        .envs(variables.iter().copied())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    String::from_utf8(output.stderr).unwrap()
}

#[test]
fn reports_invalid_settings() {
    let election = [
        ("LEADER_ELECTION", "kubernetes"),
        ("LEADER_ELECTION_LEASE", "plantsim"),
        ("POD_NAMESPACE", "jammy"),
        ("PLANTSIM_STATE_CONFIGMAP", "state"),
        ("POD_IP", "10.42.0.7"),
    ];
    for name in [
        "POD_IP",
        "PLANTSIM_STATE_CONFIGMAP",
        "LEADER_ELECTION_LEASE",
        "POD_NAMESPACE",
    ] {
        let text = refused(&[&election[..], &[(name, "")]].concat());
        let expected = format!("{name} is required when LEADER_ELECTION=kubernetes\n");
        assert_eq!(text, expected);
    }
    assert!(refused(&[("INSTANCE_ID", "")]).contains("INSTANCE_ID"));
    assert_eq!(
        refused(&[("LEADER_ELECTION", "x")]),
        "invalid LEADER_ELECTION\n"
    );
    assert!(refused(&[("PLANTSIM_DELAY_MS", "-1")]).starts_with("PLANTSIM_DELAY_MS"));
    for ratio in ["NaN", "1.1", "x"] {
        assert!(refused(&[("PLANTSIM_FAIL_RATIO", ratio)]).starts_with("PLANTSIM_FAIL_RATIO"));
    }
}

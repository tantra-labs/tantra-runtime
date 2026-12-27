use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use tantra_runtime_server::serve_config::{
    ServeEnv, ServeFile, ServeOverrides, load_server_file, resolve,
};

fn file(json: &str, dir: &Path) -> ServeFile {
    let v: serde_json::Value = serde_json::from_str(json).unwrap();
    ServeFile::from_value(v, &dir.join("tantra.jsonc"), dir).unwrap()
}

fn env_of(pairs: &'static [(&'static str, &'static str)]) -> Result<ServeEnv, String> {
    ServeEnv::from_lookup(&|k| {
        pairs
            .iter()
            .find(|(n, _)| *n == k)
            .map(|(_, v)| (*v).to_string())
    })
    .map_err(|e| e.to_string())
}

#[test]
fn flag_beats_env_beats_file_beats_default() {
    let dir = Path::new("/etc/t");
    let f = || {
        file(
            r#"{"addr":"127.0.0.1:1111","data_dir":"/f","cors_origins":["http://f"],
            "allow_insecure_bind":false,"limits":{"compute_slots":3}}"#,
            dir,
        )
    };
    let env = env_of(&[
        ("TANTRA_SERVE_ADDR", "127.0.0.1:2222"),
        ("TANTRA_DATA_DIR", "/e"),
        ("TANTRA_CORS_ORIGIN", "http://e1, http://e2"),
        ("TANTRA_ALLOW_INSECURE_BIND", "true"),
    ])
    .unwrap();
    let flags = ServeOverrides {
        addr: Some("127.0.0.1:3333".parse().unwrap()),
        data_dir: Some(PathBuf::from("/c")),
        cors_origins: Some(vec!["http://c".into()]),
        allow_insecure_bind: Some(false),
        compute_slots: Some(9),
        ..Default::default()
    };
    let a = |s: &str| s.parse::<SocketAddr>().unwrap();

    let all = resolve(Some(f()), &env, &flags).unwrap();
    assert_eq!(all.addr, a("127.0.0.1:3333"));
    assert_eq!(all.data_dir, PathBuf::from("/c"));
    assert_eq!(all.cors_origins, vec!["http://c"]);
    assert!(!all.allow_insecure_bind);
    assert_eq!(all.limits.compute_slots, 9);

    let no_flags = resolve(Some(f()), &env, &ServeOverrides::default()).unwrap();
    assert_eq!(no_flags.addr, a("127.0.0.1:2222"));
    assert_eq!(no_flags.data_dir, PathBuf::from("/e"));
    assert_eq!(no_flags.cors_origins, vec!["http://e1", "http://e2"]);
    assert!(no_flags.allow_insecure_bind);
    assert_eq!(no_flags.limits.compute_slots, 3);

    let only_file = resolve(Some(f()), &ServeEnv::default(), &ServeOverrides::default()).unwrap();
    assert_eq!(only_file.addr, a("127.0.0.1:1111"));
    assert_eq!(only_file.data_dir, PathBuf::from("/f"));
    assert_eq!(only_file.cors_origins, vec!["http://f"]);
    assert!(!only_file.allow_insecure_bind);

    let none = resolve(None, &ServeEnv::default(), &ServeOverrides::default()).unwrap();
    assert_eq!(none.addr, a("127.0.0.1:8000"));
    assert!(none.cors_origins.is_empty());
    assert!(!none.allow_insecure_bind);
    assert!(none.limits.compute_slots >= 1);
}

#[test]
fn invalid_env_value_names_the_variable() {
    let err = env_of(&[("TANTRA_SERVE_ADDR", "not-an-addr")]).unwrap_err();
    assert!(err.contains("TANTRA_SERVE_ADDR"), "{err}");
    let err = env_of(&[("TANTRA_ALLOW_INSECURE_BIND", "maybe")]).unwrap_err();
    assert!(err.contains("TANTRA_ALLOW_INSECURE_BIND"), "{err}");
}

#[test]
fn database_url_is_redacted_in_debug() {
    let env = env_of(&[
        ("TANTRA_DATABASE_URL", "postgres://u:hunter2@h/db"),
        ("TANTRA_DECISION_AUDIT_DB", "sqlite://secret_token_path.db"),
    ])
    .unwrap();
    let dbg = format!("{env:?}");
    assert!(!dbg.contains("hunter2"), "{dbg}");
    assert!(!dbg.contains("secret_token_path"), "{dbg}");
}

#[test]
fn unknown_key_in_server_block_errors() {
    let v: serde_json::Value = serde_json::from_str(r#"{"adr":"x"}"#).unwrap();
    let dir = Path::new("/d");
    assert!(ServeFile::from_value(v, &dir.join("tantra.jsonc"), dir).is_err());
    let v: serde_json::Value = serde_json::from_str(r#"{"auth":{"jwt_secret":"raw"}}"#).unwrap();
    assert!(ServeFile::from_value(v, &dir.join("tantra.jsonc"), dir).is_err());
}

#[test]
fn relative_paths_resolve_against_file_dir() {
    let dir = Path::new("/etc/t");
    let f = file(
        r#"{"data_dir":"lake","runs":{"journals_dir":"j"},"risk":{"risk_config":"r.toml"}}"#,
        dir,
    );
    let c = resolve(Some(f), &ServeEnv::default(), &ServeOverrides::default()).unwrap();
    assert_eq!(c.data_dir, PathBuf::from("/etc/t/lake"));
    assert_eq!(c.runs.journals_dir, PathBuf::from("/etc/t/j"));
    assert_eq!(c.risk.risk_config, Some(PathBuf::from("/etc/t/r.toml")));
}

#[test]
fn user_and_project_files_merge_project_wins() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = tmp.path().join("home/tantra");
    let proj = tmp.path().join("proj");
    std::fs::create_dir_all(&cfg).unwrap();
    std::fs::create_dir_all(&proj).unwrap();
    std::fs::write(
        cfg.join("tantra.jsonc"),
        r#"{ // user
          "server": { "addr": "127.0.0.1:4000", "cors_origins": ["http://user"],
                      "limits": { "burst": 7, "compute_slots": 2 } },
          "providers": {} }"#,
    )
    .unwrap();
    std::fs::write(
        proj.join("tantra.jsonc"),
        r#"{ "server": { "addr": "127.0.0.1:5000", "data_dir": "lake", },}"#,
    )
    .unwrap();
    let home = tmp.path().join("home");
    let lookup =
        move |k: &str| (k == "XDG_CONFIG_HOME").then(|| home.to_string_lossy().to_string());
    let f = load_server_file(&proj, &lookup).unwrap().unwrap();
    let c = resolve(Some(f), &ServeEnv::default(), &ServeOverrides::default()).unwrap();
    assert_eq!(c.addr, "127.0.0.1:5000".parse::<SocketAddr>().unwrap());
    assert_eq!(c.cors_origins, vec!["http://user"]);
    assert_eq!(c.limits.burst, 7);
    assert_eq!(c.limits.compute_slots, 2);
    assert_eq!(c.data_dir, proj.join("lake"));
}

#[test]
fn missing_server_block_yields_none_and_defaults() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(tmp.path().join("tantra.jsonc"), r#"{"providers":{}}"#).unwrap();
    let lookup = |_: &str| None;
    let f = load_server_file(tmp.path(), &lookup).unwrap();
    assert!(f.is_none());
    let c = resolve(f, &ServeEnv::default(), &ServeOverrides::default()).unwrap();
    assert_eq!(c.addr, "127.0.0.1:8000".parse::<SocketAddr>().unwrap());
}

#[test]
fn empty_jwt_secret_file_is_an_error_not_an_empty_key() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("jwt.key"), "  \n").unwrap();
    let f = file(r#"{"auth":{"jwt_secret_file":"jwt.key"}}"#, dir.path());
    let err = resolve(Some(f), &ServeEnv::default(), &ServeOverrides::default()).unwrap_err();
    assert!(err.to_string().contains("jwt_secret_file"), "{err}");

    std::fs::write(dir.path().join("jwt.key"), "s3cret\n").unwrap();
    let f = file(r#"{"auth":{"jwt_secret_file":"jwt.key"}}"#, dir.path());
    let c = resolve(Some(f), &ServeEnv::default(), &ServeOverrides::default()).unwrap();
    assert_eq!(c.auth.jwt_secret.as_deref(), Some("s3cret"));
}

#[test]
fn extras_env_fields_parse_and_flow_into_the_config() {
    let env = env_of(&[
        ("TANTRA_LIBRARY_MCP_CMD", "lib-mcp"),
        ("TANTRA_LIBRARY_MCP_ARGS", "  --a   b "),
        ("TANTRA_LIBRARY_DATA_ROOT", "/lib"),
        ("TANTRA_JOBS_PATH", "/j.json"),
        ("TANTRA_REGIME_INSTRUMENT", "NSE:NIFTY"),
        ("TANTRA_DECISION_AUDIT_DB", "/tmp/audit.db"),
    ])
    .unwrap();
    assert_eq!(env.library_mcp_args, vec!["--a", "b"]);
    let c = resolve(None, &env, &ServeOverrides::default()).unwrap();
    assert_eq!(c.extras.library_mcp_cmd.as_deref(), Some("lib-mcp"));
    assert_eq!(c.extras.library_mcp_args, vec!["--a", "b"]);
    assert_eq!(c.extras.library_data_root, Some(PathBuf::from("/lib")));
    assert_eq!(c.extras.jobs_path, Some(PathBuf::from("/j.json")));
    assert_eq!(c.extras.regime_instrument.as_deref(), Some("NSE:NIFTY"));
    assert_eq!(c.extras.decision_audit_db.as_deref(), Some("/tmp/audit.db"));
    assert!(!format!("{:?}", c.extras).contains("/tmp/audit.db"));

    let empty = env_of(&[
        ("TANTRA_LIBRARY_MCP_CMD", " "),
        ("TANTRA_LIBRARY_MCP_ARGS", ""),
        ("TANTRA_JOBS_PATH", ""),
        ("TANTRA_REGIME_INSTRUMENT", ""),
    ])
    .unwrap();
    assert!(empty.library_mcp_cmd.is_none());
    assert!(empty.library_mcp_args.is_empty());
    assert!(empty.jobs_path.is_none() && empty.regime_instrument.is_none());
}

#[test]
fn new_flag_fields_beat_file_values() {
    let dir = Path::new("/etc/t");
    let f = file(
        r#"{"runs":{"journals_dir":"fj","profiles_dir":"fp","portfolios_dir":"fo",
        "dossiers_dir":"fd","operator_journal":"fop"},
        "auth":{"tokens_file":"ft","audit_log_file":"fa","jwt_rsa_key":"fk"},
        "risk":{"risk_config":"fr"}}"#,
        dir,
    );
    let p = |s: &str| Some(PathBuf::from(s));
    let flags = ServeOverrides {
        tokens_file: p("/c/t"),
        audit_log_file: p("/c/a"),
        jwt_rsa_key: p("/c/k"),
        journals_dir: p("/c/j"),
        profiles_dir: p("/c/p"),
        portfolios_dir: p("/c/o"),
        dossiers_dir: p("/c/d"),
        operator_journal: p("/c/op"),
        risk_config: p("/c/r"),
        ..ServeOverrides::default()
    };
    let c = resolve(Some(f), &ServeEnv::default(), &flags).unwrap();
    assert_eq!(c.auth.tokens_file, p("/c/t"));
    assert_eq!(c.auth.audit_log_file, p("/c/a"));
    assert_eq!(c.auth.jwt_rsa_key, p("/c/k"));
    assert_eq!(c.runs.journals_dir, PathBuf::from("/c/j"));
    assert_eq!(c.runs.profiles_dir, PathBuf::from("/c/p"));
    assert_eq!(c.runs.portfolios_dir, PathBuf::from("/c/o"));
    assert_eq!(c.runs.dossiers_dir, PathBuf::from("/c/d"));
    assert_eq!(c.runs.operator_journal, p("/c/op"));
    assert_eq!(c.risk.risk_config, p("/c/r"));

    // Without flags the file values apply, and flags apply even with no file at all.
    let f2 = file(r#"{"runs":{"journals_dir":"fj"}}"#, dir);
    let c = resolve(Some(f2), &ServeEnv::default(), &ServeOverrides::default()).unwrap();
    assert_eq!(c.runs.journals_dir, PathBuf::from("/etc/t/fj"));
    let c = resolve(None, &ServeEnv::default(), &flags).unwrap();
    assert_eq!(c.runs.journals_dir, PathBuf::from("/c/j"));
}

#[test]
fn tantra_home_defaults_the_state_dirs_and_flag_or_file_still_wins() {
    let env = env_of(&[("TANTRA_HOME", "/h")]).unwrap();
    let c = resolve(None, &env, &ServeOverrides::default()).unwrap();
    assert_eq!(c.runs.journals_dir, PathBuf::from("/h/state/journals"));
    assert_eq!(c.runs.profiles_dir, PathBuf::from("/h/state/profiles"));
    assert_eq!(c.runs.portfolios_dir, PathBuf::from("/h/state/portfolios"));
    assert_eq!(c.runs.dossiers_dir, PathBuf::from("/h/state/dossiers"));

    let f = file(r#"{"runs":{"profiles_dir":"/f/p"}}"#, Path::new("/etc/t"));
    let flags = ServeOverrides {
        journals_dir: Some(PathBuf::from("/flag/j")),
        ..ServeOverrides::default()
    };
    let c = resolve(Some(f), &env, &flags).unwrap();
    assert_eq!(c.runs.journals_dir, PathBuf::from("/flag/j"));
    assert_eq!(c.runs.profiles_dir, PathBuf::from("/f/p"));
    assert_eq!(c.runs.portfolios_dir, PathBuf::from("/h/state/portfolios"));
}

#[test]
fn live_section_parses_and_validates_brokers_products_and_decimal_cash() {
    let dir = Path::new("/etc/t");
    let f = file(
        r#"{"live":{
            "enabled": true,
            "accounts": [
                {"account":"z1","broker":"zerodha","opening_cash":"250000.50"},
                {"account":"u1","broker":"Upstox","product":"intraday","opening_cash":"100000"},
                {"account":"a1","broker":"angelone","product":"normal","opening_cash":"0"}
            ]
        }}"#,
        dir,
    );
    let c = resolve(Some(f), &ServeEnv::default(), &ServeOverrides::default()).unwrap();
    assert!(c.live.enabled);
    assert_eq!(c.live.accounts.len(), 3);
    assert_eq!(
        c.live.accounts[0].broker,
        tantra_runtime_server::LiveBrokerKind::Zerodha
    );
    assert_eq!(
        c.live.accounts[0].product,
        tantra_exec_core::Product::Delivery
    );
    assert_eq!(
        c.live.accounts[0].opening_cash,
        rust_decimal::Decimal::from_str_exact("250000.50").unwrap()
    );
    assert_eq!(
        c.live.accounts[1].broker,
        tantra_runtime_server::LiveBrokerKind::Upstox
    );
    assert_eq!(
        c.live.accounts[1].product,
        tantra_exec_core::Product::Intraday
    );
    assert_eq!(
        c.live.accounts[2].broker,
        tantra_runtime_server::LiveBrokerKind::AngelOne
    );
    assert_eq!(
        c.live.accounts[2].product,
        tantra_exec_core::Product::Normal
    );

    // Invalid broker is rejected.
    let bad_broker = file(
        r#"{"live":{"enabled":true,"accounts":[{"account":"x","broker":"dhan","opening_cash":"100"}]}}"#,
        dir,
    );
    let err = resolve(
        Some(bad_broker),
        &ServeEnv::default(),
        &ServeOverrides::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("broker"), "{err}");

    // Negative opening_cash is rejected.
    let neg_cash = file(
        r#"{"live":{"enabled":true,"accounts":[{"account":"x","broker":"zerodha","opening_cash":"-1"}]}}"#,
        dir,
    );
    let err = resolve(
        Some(neg_cash),
        &ServeEnv::default(),
        &ServeOverrides::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("opening_cash"), "{err}");

    // Float / JSON number opening_cash is rejected.
    let v: serde_json::Value = serde_json::from_str(
        r#"{"live":{"enabled":true,"accounts":[{"account":"x","broker":"zerodha","opening_cash":100.5}]}}"#,
    )
    .unwrap();
    assert!(ServeFile::from_value(v, &dir.join("tantra.jsonc"), dir).is_err());

    // Scientific notation opening_cash is rejected.
    let sci_cash = file(
        r#"{"live":{"enabled":true,"accounts":[{"account":"x","broker":"zerodha","opening_cash":"1e5"}]}}"#,
        dir,
    );
    assert!(
        resolve(
            Some(sci_cash),
            &ServeEnv::default(),
            &ServeOverrides::default(),
        )
        .is_err()
    );
}

#[test]
fn telemetry_and_live_holdings_policy_parse_and_validate() {
    let dir = Path::new("/etc/t");
    let f = file(
        r#"{
            "live": {
                "enabled": true,
                "existing_holdings_policy": "allow",
                "holdings_check_interval_secs": 15,
                "accounts": [{"account":"z1","broker":"zerodha","opening_cash":"1000"}]
            },
            "telemetry": {
                "otlp_endpoint": "https://otel.example.com:4318/v1/traces",
                "service_name": "tantra-prod"
            }
        }"#,
        dir,
    );
    let c = resolve(Some(f), &ServeEnv::default(), &ServeOverrides::default()).unwrap();
    assert_eq!(
        c.live.existing_holdings_policy,
        tantra_runtime_engine::actors::ExistingHoldingsPolicy::Allow
    );
    assert_eq!(
        c.live.holdings_check_interval,
        Some(std::time::Duration::from_secs(15))
    );
    assert_eq!(
        c.telemetry.otlp_endpoint.as_deref(),
        Some("https://otel.example.com:4318/v1/traces")
    );
    assert_eq!(c.telemetry.service_name.as_deref(), Some("tantra-prod"));

    // holdings_check_interval_secs = 0 disables periodic check; default policy is Refuse.
    let f_zero = file(
        r#"{"live":{"enabled":true,"holdings_check_interval_secs":0,"accounts":[]}}"#,
        dir,
    );
    let c_zero = resolve(
        Some(f_zero),
        &ServeEnv::default(),
        &ServeOverrides::default(),
    )
    .unwrap();
    assert_eq!(
        c_zero.live.existing_holdings_policy,
        tantra_runtime_engine::actors::ExistingHoldingsPolicy::Refuse
    );
    assert_eq!(c_zero.live.holdings_check_interval, None);

    // Invalid existing_holdings_policy is rejected.
    let bad_policy = file(
        r#"{"live":{"enabled":true,"existing_holdings_policy":"ignore","accounts":[]}}"#,
        dir,
    );
    let err = resolve(
        Some(bad_policy),
        &ServeEnv::default(),
        &ServeOverrides::default(),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("existing_holdings_policy"),
        "{err}"
    );

    // Invalid otlp_endpoint is rejected.
    let bad_otlp = file(r#"{"telemetry":{"otlp_endpoint":"localhost:4317"}}"#, dir);
    let err = resolve(
        Some(bad_otlp),
        &ServeEnv::default(),
        &ServeOverrides::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("otlp_endpoint"), "{err}");

    // Unknown key in telemetry block is rejected.
    let v: serde_json::Value =
        serde_json::from_str(r#"{"telemetry":{"unknown_field":"x"}}"#).unwrap();
    assert!(ServeFile::from_value(v, &dir.join("tantra.jsonc"), dir).is_err());
}

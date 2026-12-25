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
    let env = env_of(&[("TANTRA_DATABASE_URL", "postgres://u:hunter2@h/db")]).unwrap();
    assert!(!format!("{env:?}").contains("hunter2"));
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

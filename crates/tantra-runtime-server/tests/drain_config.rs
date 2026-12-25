//! Gap 0022: `drain_grace_ms` / `drain_timeout_ms` precedence and validation.

use std::path::Path;
use std::time::Duration;

use tantra_runtime_server::serve_config::{ServeEnv, ServeFile, ServeOverrides, resolve};

fn file(json: &str) -> ServeFile {
    let dir = Path::new("/etc/t");
    let v: serde_json::Value = serde_json::from_str(json).unwrap();
    ServeFile::from_value(v, &dir.join("tantra.jsonc"), dir).unwrap()
}

fn env() -> ServeEnv {
    ServeEnv::from_lookup(&|_| None).unwrap()
}

#[test]
fn drain_defaults_then_file_then_flag() {
    let d = resolve(None, &env(), &ServeOverrides::default()).unwrap();
    assert_eq!(d.limits.drain_grace, Duration::ZERO);
    assert_eq!(d.limits.drain_timeout, Duration::from_secs(30));

    let f = || file(r#"{"limits":{"drain_grace_ms":200,"drain_timeout_ms":4000}}"#);
    let c = resolve(Some(f()), &env(), &ServeOverrides::default()).unwrap();
    assert_eq!(c.limits.drain_grace, Duration::from_millis(200));
    assert_eq!(c.limits.drain_timeout, Duration::from_millis(4000));

    let flags = ServeOverrides {
        drain_grace: Some(Duration::from_millis(5)),
        drain_timeout: Some(Duration::from_millis(6)),
        ..Default::default()
    };
    let c = resolve(Some(f()), &env(), &flags).unwrap();
    assert_eq!(c.limits.drain_grace, Duration::from_millis(5));
    assert_eq!(c.limits.drain_timeout, Duration::from_millis(6));
}

#[test]
fn zero_drain_timeout_is_rejected() {
    let f = file(r#"{"limits":{"drain_timeout_ms":0}}"#);
    assert!(resolve(Some(f), &env(), &ServeOverrides::default()).is_err());
}

//! The shipped `tantra-runtime` binary: fail-closed bind, config printing, config errors.

use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

fn run(args: &[&str], home: &std::path::Path) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tantra-runtime"))
        .args(args)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", home)
        .current_dir(home)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn tantra-runtime");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if child.try_wait().expect("try_wait").is_some() {
            return child.wait_with_output().expect("output");
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("tantra-runtime did not exit within 20s: {args:?}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn insecure_bind_without_auth_fails_closed() {
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let out = run(
        &["--addr", "0.0.0.0:0", "--data-dir", data.to_str().unwrap()],
        tmp.path(),
    );
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("refusing to bind non-loopback address"),
        "stderr should name the insecure bind: {stderr}"
    );
}

#[test]
fn print_config_shows_addr_and_exits_zero() {
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    let out = run(
        &[
            "--print-config",
            "--addr",
            "127.0.0.1:0",
            "--data-dir",
            data.to_str().unwrap(),
        ],
        tmp.path(),
    );
    assert_eq!(out.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&out.stdout).contains("127.0.0.1:0"));
}

#[test]
fn zero_compute_slots_is_a_config_error() {
    let tmp = tempfile::tempdir().unwrap();
    let out = run(
        &["--compute-slots", "0", "--addr", "127.0.0.1:0"],
        tmp.path(),
    );
    assert_eq!(out.status.code(), Some(2));
}

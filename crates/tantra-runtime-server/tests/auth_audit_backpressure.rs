//! A full auth audit queue drops lines instead of blocking requests (gap 0025).
//!
//! The audit file is a FIFO nobody reads yet, so the writer thread blocks in `open` and the
//! bounded queue fills deterministically. Unix only (`mkfifo`).
#![cfg(unix)]

use std::io::Read;
use std::process::Command;
use std::time::Duration;

use axum::http::HeaderMap;
use tantra_runtime_server::{AuthLayer, FileTokenStore};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_audit_queue_drops_lines_without_blocking_requests() {
    let dir = tempfile::tempdir().unwrap();
    let tokens = dir.path().join("tokens.toml");
    std::fs::write(&tokens, "").unwrap();
    let fifo = dir.path().join("audit.fifo");
    assert!(
        Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );

    let store = FileTokenStore::new(tokens).unwrap();
    let layer = AuthLayer::from_parts_with_audit_capacity(Some(store), Some(fifo.clone()), None, 1);

    // Driven on another worker so a blocking send would trip the timeout instead of hanging.
    let drive = tokio::spawn(async move {
        for _ in 0..50 {
            let denied = layer
                .extract("GET", "/api/v2/instruments", &HeaderMap::new(), None)
                .await;
            assert!(denied.is_err());
        }
        layer
    });
    let layer = tokio::time::timeout(Duration::from_secs(10), drive)
        .await
        .expect("audit logging must never block the request path")
        .unwrap();

    // Unblock the writer, then drop the layer so the writer thread sees the queue close.
    let reader_path = fifo.clone();
    let reader = std::thread::spawn(move || {
        let mut text = String::new();
        std::fs::File::open(reader_path)
            .unwrap()
            .read_to_string(&mut text)
            .unwrap();
        text
    });
    drop(layer);
    let text = reader.join().unwrap();
    let lines = text.lines().count();
    assert!(
        (1..=2).contains(&lines),
        "capacity 1 keeps at most the queued line (+1 in flight), got {lines}"
    );
}

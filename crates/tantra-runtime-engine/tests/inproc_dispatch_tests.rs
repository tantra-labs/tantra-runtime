//! Integration tests for HTTP-free in-process dispatch (`tantra_runtime_engine::inproc`).

use tantra_runtime_api::ResponseEnvelope;
use tantra_runtime_engine::inproc::{InprocConfig, InprocDispatcher};
use tempfile::TempDir;

#[tokio::test]
async fn dispatch_health_returns_ok_envelope() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = InprocConfig::new(dir.path());
    let dispatcher = InprocDispatcher::new(&cfg).expect("create dispatcher");

    let (status, body) = dispatcher.dispatch("GET", "/api/v2/health", &[], &[]).await;
    assert_eq!(status, 200);

    let env: ResponseEnvelope<serde_json::Value> =
        serde_json::from_slice(&body).expect("valid response envelope");
    let data = env.into_result().expect("success payload");
    assert_eq!(data["status"], "ok");
    assert_eq!(data["library"], "disabled");
    assert_eq!(data["risk_persistence"], "disabled");

    dispatcher.shutdown();
}

#[tokio::test]
async fn dispatch_unknown_route_returns_404_not_found() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = InprocConfig::new(dir.path());
    let dispatcher = InprocDispatcher::new(&cfg).expect("create dispatcher");

    let (status, body) = dispatcher
        .dispatch("GET", "/api/v2/no-such-route", &[], &[])
        .await;
    assert_eq!(status, 404);

    let env: ResponseEnvelope<serde_json::Value> =
        serde_json::from_slice(&body).expect("valid error envelope");
    let err = env.into_result().expect_err("expected error");
    assert_eq!(err.code.as_str(), "not_found");

    dispatcher.shutdown();
}

#[tokio::test]
async fn dispatch_invalid_backtest_body_returns_422() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = InprocConfig::new(dir.path());
    let dispatcher = InprocDispatcher::new(&cfg).expect("create dispatcher");

    let (status, body) = dispatcher
        .dispatch("POST", "/api/v2/backtests", &[], b"{}")
        .await;
    assert_eq!(status, 422);

    let env: ResponseEnvelope<serde_json::Value> =
        serde_json::from_slice(&body).expect("valid error envelope");
    let err = env.into_result().expect_err("expected validation error");
    assert_eq!(err.code.as_str(), "validation_invalid_request");

    dispatcher.shutdown();
}

#[tokio::test]
async fn dispatch_missing_backtest_journal_returns_404() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = InprocConfig::new(dir.path());
    let dispatcher = InprocDispatcher::new(&cfg).expect("create dispatcher");

    let (status, body) = dispatcher
        .dispatch("GET", "/api/v2/backtests/nonexistent-id/journal", &[], &[])
        .await;
    assert_eq!(status, 404);

    let env: ResponseEnvelope<serde_json::Value> =
        serde_json::from_slice(&body).expect("valid error envelope");
    let err = env.into_result().expect_err("expected not_found error");
    assert_eq!(err.code.as_str(), "not_found");

    dispatcher.shutdown();
}

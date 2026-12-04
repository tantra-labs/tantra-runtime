//! `backtest_submit` / `backtest_get` (async and blocking): request body carries `seed`,
//! the v2 envelope decodes into `BacktestResponse`.

use axum::Json;
use axum::Router;
use axum::extract::Path;
use axum::routing::{get, post};
use serde_json::{Value, json};
use tantra_runtime_api::client::{BlockingRuntimeClient, RuntimeClient};
use tantra_runtime_api::{BacktestRequest, RunStatus};

async fn submit(Json(body): Json<Value>) -> Json<Value> {
    // Echo seed and strategy through the run id so the test can assert the wire body.
    let run_id = format!(
        "run-{}-{}",
        body["seed"],
        body["strategy"].as_str().unwrap_or("?")
    );
    Json(json!({
        "api_version": "v2",
        "schema_version": "1",
        "data": {"run_id": run_id, "status": "pending"}
    }))
}

async fn fetch(Path(id): Path<String>) -> Json<Value> {
    Json(json!({
        "api_version": "v2",
        "schema_version": "1",
        "data": {"run_id": id, "status": "running"}
    }))
}

fn request() -> BacktestRequest {
    BacktestRequest {
        strategy: Some("sma".to_owned()),
        seed: Some(42),
        ..BacktestRequest::default()
    }
}

async fn serve() -> String {
    let app = Router::new()
        .route("/api/v2/backtests", post(submit))
        .route("/api/v2/backtests/:id", get(fetch));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn async_submit_sends_seed_and_decodes() {
    let base = serve().await;
    let client = RuntimeClient::new(&base, None).expect("client");
    let out = client.backtest_submit(&request()).await.expect("submit");
    assert_eq!(out.run_id, "run-42-sma");
    assert_eq!(out.status, RunStatus::Pending);
}

#[tokio::test]
async fn async_get_decodes() {
    let base = serve().await;
    let client = RuntimeClient::new(&base, None).expect("client");
    let out = client.backtest_get("abc").await.expect("get");
    assert_eq!(out.run_id, "abc");
    assert_eq!(out.status, RunStatus::Running);
}

#[tokio::test(flavor = "multi_thread")]
async fn blocking_submit_and_get() {
    let base = serve().await;
    tokio::task::spawn_blocking(move || {
        let client = BlockingRuntimeClient::new(&base, None).expect("client");
        let out = client.backtest_submit(&request()).expect("submit");
        assert_eq!(out.run_id, "run-42-sma");
        let got = client.backtest_get("xyz").expect("get");
        assert_eq!(got.run_id, "xyz");
        assert_eq!(got.status, RunStatus::Running);
    })
    .await
    .expect("join");
}

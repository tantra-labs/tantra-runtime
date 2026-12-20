//! Gap 0018: runs, run journals/events and compiled strategies are scoped to the `Caller`;
//! a foreign id answers 404, lists exclude foreign runs, `admin` sees every run.

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use support::*;
use tantra_runtime_api_rest::{ApiConfig, AppState, api_router_with_config};
use tower::util::ServiceExt;

fn v2(uri: &str) -> String {
    format!("/api/v2{uri}")
}

fn token_toml(entries: &[(&str, &str, &str)]) -> String {
    entries
        .iter()
        .map(|(id, plain, scopes)| {
            let hex = hex::encode(Sha256::digest(plain.as_bytes()));
            format!(
                "[[tokens]]\ntoken_id = \"{id}\"\ntoken_hash = \"sha256:{hex}\"\nscopes = [{scopes}]\nlabel = \"t\"\ncreated_at = \"2026-01-01T00:00:00Z\"\n"
            )
        })
        .collect()
}

struct Harness {
    router: Router,
    _scratch: Scratch,
    _tokens: tempfile::TempDir,
}

fn harness(name: &str) -> Harness {
    let scratch = Scratch::new(name);
    let tokens = tempfile::tempdir().unwrap();
    let path = tokens.path().join("tokens.toml");
    std::fs::write(
        &path,
        token_toml(&[
            ("alice", "alice-secret", "\"read\", \"research\""),
            ("bob", "bob-secret", "\"read\", \"research\""),
            ("root", "root-secret", "\"read\", \"research\", \"admin\""),
        ]),
    )
    .unwrap();
    let mut config = ApiConfig::default();
    config.auth.tokens_file = Some(path);
    let clock = FakeClock::at(T0);
    let store = Arc::new(store(scratch.journals(), &clock));
    let catalog = Arc::new(tantra_runtime_api_rest::CallerStrategies::default());
    let service = tantra_runtime_api_rest::RunService::start(
        store,
        real_executor(),
        catalog.clone(),
        tantra_runtime_api_rest::StrategyRegistry::builtin(),
        config_for_tests(),
    );
    let reader = fixture_reader();
    let mut state = AppState::new(reader.clone(), reader.clone(), reader.clone(), reader)
        .with_run_service(service);
    state.strategies = catalog;
    Harness {
        router: api_router_with_config(state, &config).unwrap(),
        _scratch: scratch,
        _tokens: tokens,
    }
}

fn config_for_tests() -> tantra_runtime_api_rest::RunServiceConfig {
    config(1, 8, 500)
}

async fn call(
    h: &Harness,
    token: &str,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(v2(uri))
        .header("authorization", format!("Bearer {token}-secret"));
    let body = match body {
        Some(v) => {
            req = req.header("content-type", "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let res = h
        .router
        .clone()
        .oneshot(req.body(body).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn submit(h: &Harness, token: &str, seed: u64) -> String {
    let body = serde_json::to_value(sma_request(seed)).unwrap();
    let (status, body) = call(h, token, "POST", "/backtests", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["data"]["run_id"].as_str().unwrap().to_owned()
}

async fn wait_done(h: &Harness, token: &str, id: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, body) = call(h, token, "GET", &format!("/backtests/{id}"), None).await;
        if matches!(
            body["data"]["status"].as_str(),
            Some("completed" | "failed")
        ) {
            return;
        }
        assert!(Instant::now() < deadline, "run never finished");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn manifest(name: &str) -> Value {
    let tcs = json!({"symbol": "TCS", "exchange": "NSE"});
    json!({
        "api_version": "1.0.0", "name": name, "source_hash": "sha256:abc",
        "universe": {"explicit": [tcs]}, "subscriptions": {"instruments": [tcs]},
        "driving_timeframe": {"interval": 1, "aggregation": "day"}, "warmup_bars": 20
    })
}

#[tokio::test]
async fn a_foreign_run_is_404_everywhere_and_absent_from_lists() {
    let h = harness("iso-runs");
    let id = submit(&h, "alice", 1).await;
    wait_done(&h, "alice", &id).await;

    for uri in [
        format!("/backtests/{id}"),
        format!("/backtests/{id}/journal"),
        format!("/backtests/{id}/events"),
    ] {
        let (status, _) = call(&h, "bob", "GET", &uri, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
        let (status, _) = call(&h, "alice", "GET", &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}");
    }

    let (_, bobs) = call(&h, "bob", "GET", "/backtests", None).await;
    assert_eq!(bobs["data"].as_array().unwrap().len(), 0);
    let (_, alices) = call(&h, "alice", "GET", "/backtests", None).await;
    assert_eq!(alices["data"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn admin_sees_every_run() {
    let h = harness("iso-admin");
    let id = submit(&h, "alice", 1).await;
    wait_done(&h, "alice", &id).await;
    let (status, _) = call(&h, "root", "GET", &format!("/backtests/{id}"), None).await;
    assert_eq!(status, StatusCode::OK);
    let (_, all) = call(&h, "root", "GET", "/backtests", None).await;
    assert_eq!(all["data"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn compiled_strategies_are_per_caller() {
    let h = harness("iso-strat");
    let (status, compiled) = call(
        &h,
        "alice",
        "POST",
        "/strategies",
        Some(json!({"manifest": manifest("sma_crossover")})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{compiled}");
    let strategy_id = compiled["data"]["id"].as_str().unwrap().to_owned();

    let (_, bobs) = call(&h, "bob", "GET", "/strategies", None).await;
    assert_eq!(bobs["data"]["strategies"].as_array().unwrap().len(), 0);
    let (_, alices) = call(&h, "alice", "GET", "/strategies", None).await;
    assert_eq!(alices["data"]["strategies"].as_array().unwrap().len(), 1);

    // Bob cannot resolve Alice's strategy id; Alice can.
    let mut request = serde_json::to_value(sma_request(1)).unwrap();
    request["strategy"] = json!(strategy_id);
    let (status, _) = call(&h, "bob", "POST", "/backtests", Some(request.clone())).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, body) = call(&h, "alice", "POST", "/backtests", Some(request)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

//! `research_dossiers` / `research_dossier` decode the v2 envelope into the typed
//! `tantra-runtime-api` DTOs (tantra-ui plan 0012: CLI `tantra dossier`, TUI research pane).

use axum::Json;
use axum::Router;
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::routing::get;
use serde_json::{Value, json};
use std::collections::HashMap;
use tantra_runtime_api::client::{ClientError, RuntimeClient};

async fn list(Query(q): Query<HashMap<String, String>>) -> Json<Value> {
    let question = format!("limit={}", q.get("limit").map_or("none", String::as_str));
    Json(json!({
        "api_version": "v2",
        "schema_version": "1",
        "data": {"dossiers": [{
            "dossier_id": "00000000-0000-4000-8000-000000000001",
            "use_case": "capital_deployment",
            "claimed_status": "verified",
            "server_status": "partial_unavailable",
            "question": question,
            "created_at": "2026-11-30T10:00:00Z"
        }]}
    }))
}

async fn one(Path(id): Path<String>) -> (StatusCode, Json<Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({
            "api_version": "v2",
            "schema_version": "1",
            "data": null,
            "error": {"code": "not_found", "message": format!("no dossier {id}"), "retryable": false}
        })),
    )
}

async fn serve() -> RuntimeClient {
    let app = Router::new()
        .route("/api/v2/research/dossiers", get(list))
        .route("/api/v2/research/dossiers/:id", get(one));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    RuntimeClient::new(&format!("http://{addr}"), None).expect("client")
}

#[tokio::test]
async fn list_decodes_meta_and_forwards_limit() {
    let client = serve().await;
    let out = client.research_dossiers(Some(5)).await.expect("list");
    assert_eq!(out.dossiers.len(), 1);
    assert_eq!(out.dossiers[0].question, "limit=5");
    let all = client.research_dossiers(None).await.expect("list");
    assert_eq!(all.dossiers[0].question, "limit=none");
}

#[tokio::test]
async fn missing_dossier_maps_to_http_404() {
    let client = serve().await;
    match client.research_dossier("missing id").await {
        Err(ClientError::Http { status: 404, .. }) => {}
        other => panic!("expected 404, got {other:?}"),
    }
}

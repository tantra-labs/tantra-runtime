//! Request paths read time through the injected clock (gap 0025).

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{DateTime, Utc};
use tantra_runtime_engine::runtime::clock::FixedWallClock;
use tantra_runtime_server::{ApiConfig, AppState, McpSessions, api_router_with_config};
use tower::util::ServiceExt;

fn at(rfc3339: &str) -> Arc<FixedWallClock> {
    Arc::new(FixedWallClock(
        DateTime::parse_from_rfc3339(rfc3339)
            .unwrap()
            .with_timezone(&Utc),
    ))
}

/// A token file whose only token (`reader-secret`) expires on 2030-01-01.
fn expiring_token_file(dir: &tempfile::TempDir) -> std::path::PathBuf {
    use sha2::{Digest, Sha256};
    let path = dir.path().join("tokens.toml");
    let digest = hex::encode(Sha256::digest(b"reader-secret"));
    std::fs::write(
        &path,
        format!(
            "[[tokens]]\ntoken_id = \"reader\"\ntoken_hash = \"sha256:{digest}\"\n\
             scopes = [\"read\"]\nlabel = \"test\"\ncreated_at = \"2026-01-01T00:00:00Z\"\n\
             expires_at = \"2030-01-01T00:00:00Z\"\n"
        ),
    )
    .unwrap();
    path
}

async fn instruments_status(now: &str) -> StatusCode {
    let dir = tempfile::tempdir().unwrap();
    let mut config = ApiConfig::default();
    config.auth.tokens_file = Some(expiring_token_file(&dir));
    let state = AppState::default().with_clock(at(now));
    let router = api_router_with_config(state, &config).unwrap();
    let req = Request::builder()
        .method("GET")
        .uri("/api/v2/instruments")
        .header("authorization", "Bearer reader-secret")
        .body(Body::empty())
        .unwrap();
    router.oneshot(req).await.unwrap().status()
}

#[tokio::test]
async fn token_expiry_follows_the_injected_clock() {
    assert_eq!(
        instruments_status("2031-01-02T10:00:00Z").await,
        StatusCode::UNAUTHORIZED
    );
    assert_ne!(
        instruments_status("2029-06-01T10:00:00Z").await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn mcp_sessions_idle_out_on_the_supplied_time() {
    let callers = tantra_runtime_engine::exec::chat_portfolio::SessionCallers::new();
    let sessions = McpSessions::new();
    let t0 = at("2031-01-02T10:00:00Z").0;
    let key = sessions.open_at("alice", &callers, t0).await.unwrap();
    assert!(sessions.touch_at(&key, "alice", t0).await.is_some());
    let later = t0 + chrono::Duration::days(30);
    assert_eq!(sessions.prune_idle(later, &callers).await, 1);
    assert!(sessions.touch_at(&key, "alice", later).await.is_none());
}

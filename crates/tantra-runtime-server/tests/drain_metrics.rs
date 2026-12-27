//! Gap 0022: `/metrics` (admin scope), the draining readiness check and the drain sequence.

mod support;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use sha2::{Digest, Sha256};
use tantra_runtime_api::SessionStatusDto;
use tantra_runtime_server::{
    ApiConfig, AppState, LiveHealth, api_router_with, api_router_with_config,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::util::ServiceExt;

async fn get(router: &Router, uri: &str, token: Option<&str>) -> (StatusCode, String) {
    let mut req = Request::builder().uri(uri);
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let res = router
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

fn touch_series(state: &AppState) {
    state.metrics().set_mailbox_queue_depth("probe", 3);
    state.metrics().update_otr("algo", "TCS", 1.5);
    tantra_exec_core::telemetry::BROKER_METRICS
        .rate_limit_queue_depth
        .with_label_values(&["probe-broker", "high"])
        .set(1);
}

fn auth_router(state: AppState) -> (Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tokens.toml");
    let entry = |id: &str, plain: &str, scopes: &str| {
        let hex = hex::encode(Sha256::digest(plain.as_bytes()));
        format!(
            "[[tokens]]\ntoken_id = \"{id}\"\ntoken_hash = \"sha256:{hex}\"\nscopes = [{scopes}]\nlabel = \"t\"\ncreated_at = \"2026-01-01T00:00:00Z\"\n"
        )
    };
    std::fs::write(
        &path,
        entry("admin", "admin-secret", "\"admin\"") + &entry("reader", "reader-secret", "\"read\""),
    )
    .unwrap();
    let mut config = ApiConfig::default();
    config.auth.tokens_file = Some(path);
    (api_router_with_config(state, &config).unwrap(), dir)
}

#[tokio::test]
async fn metrics_requires_admin_and_serves_actor_and_broker_series() {
    let state = AppState::default();
    touch_series(&state);
    let (router, _dir) = auth_router(state);

    let (status, _) = get(&router, "/metrics", None).await;
    assert!(matches!(
        status,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
    ));
    let (status, _) = get(&router, "/metrics", Some("reader-secret")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, body) = get(&router, "/metrics", Some("admin-secret")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains("tantra_"), "{body}");
    assert!(body.contains("broker_rate_limit_queue_depth"), "{body}");
}

#[tokio::test]
async fn metrics_is_open_when_auth_is_disabled() {
    let state = AppState::default();
    touch_series(&state);
    let (status, body) = get(&api_router_with(state), "/metrics", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("tantra_"));
}

#[tokio::test]
async fn readyz_reports_draining_ok_then_503() {
    let state = AppState::default();
    let router = api_router_with(state.clone());
    let (status, body) = get(&router, "/readyz", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("\"draining\":\"ok\""), "{body}");
    state.begin_drain();
    let (status, body) = get(&router, "/readyz", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("\"status\":\"draining\""), "{body}");
}

fn config(grace_ms: u64, timeout_ms: u64) -> ApiConfig {
    let mut config = ApiConfig::default();
    config.limits.drain_grace = Duration::from_millis(grace_ms);
    config.limits.drain_timeout = Duration::from_millis(timeout_ms);
    config
}

async fn raw_get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    out
}

#[tokio::test]
async fn shutdown_serves_503_readyz_during_grace_then_returns_ok() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let cfg = config(500, 5000);
    let server = tokio::spawn(async move {
        tantra_runtime_server::serve_with_config(listener, AppState::default(), &cfg, async {
            let _ = rx.await;
        })
        .await
    });
    assert!(raw_get(addr, "/readyz").await.starts_with("HTTP/1.1 200"));
    tx.send(()).unwrap();
    // Poll until the drain flag is visible; the grace keeps the listener open meanwhile.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(450);
    let during = loop {
        let r = raw_get(addr, "/readyz").await;
        if r.starts_with("HTTP/1.1 503") || tokio::time::Instant::now() >= deadline {
            break r;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(during.starts_with("HTTP/1.1 503"), "{during}");
    assert!(during.contains("draining"), "{during}");
    let done = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    assert!(done.is_ok(), "{done:?}");
}

#[tokio::test]
async fn open_connection_past_the_deadline_fails_the_drain() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let cfg = config(0, 300);
    let server = tokio::spawn(async move {
        tantra_runtime_server::serve_with_config(listener, AppState::default(), &cfg, async {
            let _ = rx.await;
        })
        .await
    });
    // A request whose headers never finish keeps its connection in flight.
    let mut held = tokio::net::TcpStream::connect(addr).await.unwrap();
    held.write_all(b"GET /livez HTTP/1.1\r\nHost: t\r\n")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    tx.send(()).unwrap();
    let done = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    let err = done.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut, "{err}");
    drop(held);
}

#[tokio::test]
async fn readyz_reports_unhealthy_live_health_and_broker_session() {
    let lh = Arc::new(tokio::sync::RwLock::new(LiveHealth {
        supervisor_healthy: true,
        feed_lag_ms: Some(100),
        max_feed_lag_ms: Some(500),
    }));
    let state = AppState::default()
        .with_live_health(Arc::clone(&lh))
        .with_session_status(SessionStatusDto {
            active: true,
            holder: Some("node-1".to_string()),
            epoch: Some(1),
            state: "active".to_string(),
            ticker_state: "active".to_string(),
            egress_ok: true,
            held_by_other: false,
        });
    let router = api_router_with(state.clone());

    let (status, body) = get(&router, "/readyz", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains("\"live_execution\":\"ok\""), "{body}");
    assert!(body.contains("\"feed_lag\":\"ok\""), "{body}");
    assert!(body.contains("\"broker_session\":\"ok\""), "{body}");

    lh.write().await.supervisor_healthy = false;
    let (status, body) = get(&router, "/readyz", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("\"live_execution\":\"failing\""), "{body}");

    lh.write().await.supervisor_healthy = true;
    lh.write().await.feed_lag_ms = Some(1_000);
    let (status, body) = get(&router, "/readyz", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("\"feed_lag\":\"failing\""), "{body}");

    lh.write().await.feed_lag_ms = Some(100);
    {
        let mut sess = state.session_status.write().await;
        sess.active = false;
        sess.state = "renew_failed".to_string();
    }
    let (status, body) = get(&router, "/readyz", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("\"broker_session\":\"failing\""), "{body}");
}

#[tokio::test]
async fn sse_stream_emits_shutdown_and_closes_on_drain() {
    let dir = tempfile::tempdir().unwrap();
    let clock = support::FakeClock::at(support::T0);
    let store = Arc::new(support::store(dir.path().to_path_buf(), &clock));
    let service = support::start_service(
        Arc::clone(&store),
        support::real_executor(),
        tantra_runtime_server::RunServiceConfig::default(),
    );
    let c = support::compiled();
    let manifest = store
        .submit(
            tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID,
            c.id,
            c.ir,
            support::backtest_request(1),
        )
        .unwrap();
    let run_id = manifest.run_id.as_str().to_string();
    let state = AppState::default().with_run_service(service);
    let drain_handle = state.clone();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let cfg = config(200, 1_500);
    let server = tokio::spawn(async move {
        tantra_runtime_server::serve_with_config(listener, state, &cfg, async {
            let _ = rx.await;
        })
        .await
    });

    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET /api/v2/backtests/{run_id}/events HTTP/1.1\r\nHost: t\r\nAccept: text/event-stream\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();

    // Wait for initial SSE status frame to arrive.
    let mut buf = vec![0u8; 4096];
    let mut acc = String::new();
    let read_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !acc.contains("\"status\"") && tokio::time::Instant::now() < read_deadline {
        let n = tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0, "unexpected EOF before initial SSE frame");
        acc.push_str(&String::from_utf8_lossy(&buf[..n]));
    }
    assert!(acc.starts_with("HTTP/1.1 200"), "{acc}");
    assert!(acc.contains("\"status\""), "{acc}");

    // Trigger drain: SSE stream should emit `event: shutdown` and close cleanly so server returns Ok(()).
    drain_handle.begin_drain();
    tx.send(()).unwrap();

    let mut rest = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut rest))
        .await
        .expect("SSE stream should close on drain")
        .unwrap();
    let tail = String::from_utf8_lossy(&rest);
    assert!(tail.contains("event: shutdown"), "{tail}");
    assert!(tail.contains("data: draining"), "{tail}");

    let done = tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    assert!(done.is_ok(), "{done:?}");
}

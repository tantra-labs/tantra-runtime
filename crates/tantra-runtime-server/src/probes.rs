//! Kubernetes-style probes and request correlation (gap 0022).
//!
//! * `GET /livez`: the process answers; no dependency is touched.
//! * `GET /readyz`: 200 only when every configured dependency answers (database ping,
//!   lakehouse root readable); otherwise 503 with the failing checks named.
//! * [`request_id`]: every response carries `x-request-id` (the caller's, when it is a short
//!   visible-ASCII token, else a fresh UUID) and the request runs inside a span carrying it.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use tracing::Instrument;

use crate::AppState;

const REQUEST_ID: &str = "x-request-id";
const MAX_REQUEST_ID_LEN: usize = 128;

/// `GET /livez`.
pub(crate) async fn get_livez() -> Response {
    Json(json!({"status": "alive"})).into_response()
}

/// `GET /readyz`.
pub(crate) async fn get_readyz(State(state): State<Arc<AppState>>) -> Response {
    let mut checks = serde_json::Map::new();
    let mut ready = true;

    if let Some(db) = state.database.as_ref() {
        let ok = db.ping().await.is_ok();
        ready &= ok;
        checks.insert("database".into(), status(ok));
    }
    if let Some(root) = state.lakehouse_root() {
        let root = root.to_path_buf();
        let ok = tokio::task::spawn_blocking(move || std::fs::read_dir(root).is_ok())
            .await
            .unwrap_or(false);
        ready &= ok;
        checks.insert("lakehouse".into(), status(ok));
    }
    if let Some(lh) = state.live_health() {
        let h = lh.read().await;
        let sup_ok = h.supervisor_healthy;
        ready &= sup_ok;
        checks.insert("live_execution".into(), status(sup_ok));
        if let (Some(lag), Some(max)) = (h.feed_lag_ms, h.max_feed_lag_ms) {
            let lag_ok = lag <= max;
            ready &= lag_ok;
            checks.insert("feed_lag".into(), status(lag_ok));
        }
    }
    let sess = state.current_session_status().await;
    if state.session_gateway.is_some() || sess.state != "inactive" || sess.active || !sess.egress_ok
    {
        let session_ok = sess.active && sess.egress_ok;
        ready &= session_ok;
        checks.insert("broker_session".into(), status(session_ok));
    }
    let draining = state.is_draining();
    checks.insert(
        "draining".into(),
        json!(if draining { "draining" } else { "ok" }),
    );
    ready &= !draining;
    let code = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        code,
        Json(json!({
            "status": if draining { "draining" } else if ready { "ready" } else { "not_ready" },
            "checks": Value::Object(checks),
        })),
    )
        .into_response()
}

/// `GET /metrics`: actor series from the state's collector plus the broker series of the
/// default prometheus registry, in the text exposition format.
pub(crate) async fn get_metrics(State(state): State<Arc<AppState>>) -> Response {
    use prometheus::Encoder;
    once_cell_force_broker();
    let mut families = state.metrics().registry().gather();
    families.extend(prometheus::gather());
    let mut buf = Vec::new();
    match prometheus::TextEncoder::new().encode(&families, &mut buf) {
        Ok(()) => (
            StatusCode::OK,
            [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
            buf,
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("metrics export failed: {e}"),
        )
            .into_response(),
    }
}

fn once_cell_force_broker() {
    let _ = &*tantra_exec_core::telemetry::BROKER_METRICS;
}

fn status(ok: bool) -> Value {
    json!(if ok { "ok" } else { "failing" })
}

fn acceptable(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_REQUEST_ID_LEN && id.bytes().all(|b| b.is_ascii_graphic())
}

/// Sets or propagates `x-request-id` and opens a span carrying it.
pub async fn request_id(mut request: Request, next: Next) -> Response {
    let name = HeaderName::from_static(REQUEST_ID);
    let id = request
        .headers()
        .get(&name)
        .and_then(|v| v.to_str().ok())
        .filter(|v| acceptable(v))
        .map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned);
    if let Ok(value) = HeaderValue::from_str(&id) {
        request.headers_mut().insert(name.clone(), value);
    }
    let span = tracing::info_span!("request", request_id = %id);
    let mut response = next.run(request).instrument(span).await;
    if let Ok(value) = HeaderValue::from_str(&id) {
        response.headers_mut().insert(name, value);
    }
    response
}

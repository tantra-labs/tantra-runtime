//! `GET` / `PUT /trading-state`: read and change the operator trading state at runtime
//! (ADR 0018 decision 7). The state is the shared risk gate's global state (ADR 0008 §3.5), so the order gate and
//! `POST /positions/close` see a change on the next request. Every transition is allowed; a
//! `PUT` of the current state is a no-op that answers `previous == state`, except that a halt
//! on top of the gate's own limit halt is recorded as the operator's (it survives a new day).
//!
//! A change is logged through `tracing` and, when [`AppState::with_operator_journal`] set a
//! path, appended to that NDJSON journal ([`tantra_runtime_engine::runtime::operator_journal`]); the auth audit log
//! records who called which route, not bodies, so the reason and the caller's identity go
//! there. A no-op is not journaled.

use std::sync::Arc;

use axum::Extension;
use axum::extract::State;
use axum::response::Response;
use tantra_runtime_api::{TradingStateChange, TradingStateRequest, TradingStateResponse};
use tracing::info;

use crate::auth::TokenInfo;
use crate::market::success;
use crate::{ApiJson, AppState};

/// `GET /trading-state`: the state in force.
pub(crate) async fn get_trading_state(State(state): State<Arc<AppState>>) -> Response {
    success(TradingStateResponse {
        state: state.trading_state(),
    })
}

/// `PUT /trading-state`: set the state and report the one it replaced.
pub(crate) async fn put_trading_state(
    State(state): State<Arc<AppState>>,
    token: Option<Extension<TokenInfo>>,
    ApiJson(request): ApiJson<TradingStateRequest>,
) -> Response {
    let (previous, changed) = state.apply_trading_state(request.state, request.reason.as_deref());
    let reason = request.reason.as_deref().unwrap_or("");
    if changed {
        // The halt is already in force in memory; a failed write must not fail the request.
        let at = state.clock.now();
        if let Err(err) = state.persist_risk_snapshot(at).await {
            tracing::error!(error = %err, "persisting the risk gate snapshot failed");
        }
        info!(from = ?previous, to = ?request.state, reason, "trading state changed");
        if let Some(path) = &state.operator_journal {
            let path = path.clone();
            let token_id = token.as_ref().map(|t| t.token_id.clone());
            let (to, why) = (request.state, request.reason.clone());
            // Sync file append: off the async workers (gap 0025).
            let _ = tokio::task::spawn_blocking(move || {
                tantra_runtime_engine::runtime::operator_journal::record_change(
                    &path,
                    at,
                    previous,
                    to,
                    why.as_deref(),
                    token_id.as_deref(),
                );
            })
            .await;
        }
    } else {
        info!(state = ?request.state, reason, "trading state unchanged");
    }
    success(TradingStateChange {
        state: request.state,
        previous,
    })
}

//! `GET` / `PUT /trading-state`: read and change the operator trading state at runtime
//! (ADR 0018 decision 7). The state is the shared risk gate's global state (ADR 0008 §3.5), so the order gate and
//! `POST /positions/close` see a change on the next request. A `PUT` of the current state is a
//! no-op that answers `previous == state`, except that a halt on top of the gate's own limit
//! halt is recorded as the operator's (it survives a new day). While a daily-loss or
//! order-to-trade halt is in force, `active` and `reducing` answer 409 unless the request sets
//! `override_limit_halt`.
//!
//! A change is logged through `tracing` and, when [`AppState::with_operator_journal`] set a
//! path, appended to that NDJSON journal ([`tantra_runtime_engine::runtime::operator_journal`]); the auth audit log
//! records who called which route, not bodies, so the reason and the caller's identity go
//! there. A no-op is not journaled.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use axum::Extension;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::json;
use tantra_runtime_api::{
    ErrorCode, ErrorDetail, TradingState, TradingStateChange, TradingStateRequest,
    TradingStateResponse,
};
use tantra_runtime_persistence::TradingStateEventStoreError;
use tracing::info;

use crate::auth::TokenInfo;
use crate::market::{failure, success};
use crate::state::LimitHaltInForce;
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
    let operator = match &token {
        Some(t) => tantra_risk::OperatorId::new(format!("token:{}", t.token_id)),
        None => Ok(tantra_risk::OperatorId::service("rest-anonymous")),
    }
    .unwrap_or_else(|_| tantra_risk::OperatorId::service("rest-anonymous"));
    let (previous, changed) = match state.apply_trading_state(
        request.state,
        request.reason.as_deref(),
        &operator,
        request.override_limit_halt,
    ) {
        Ok(applied) => {
            // This replica's operator decided: drop any remote intent deferred behind a limit
            // halt. A refused request (409 below) changes nothing, so the intent stays.
            *state
                .pending_remote_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
            applied
        }
        Err(LimitHaltInForce { cause }) => {
            return failure(
                StatusCode::CONFLICT,
                ErrorDetail::new(ErrorCode::Conflict, "a limit halt is in force").with_context(
                    json!({
                        "reason": "limit_halt_in_force",
                        "cause": cause,
                        "hint": "set override_limit_halt to lift it",
                    }),
                ),
            );
        }
    };
    let reason = request.reason.as_deref().unwrap_or("");
    let mut not_replicated = false;
    // Every request is logged, also a no-op, so the intent reaches replicas whose state differs.
    if let Some(store) = &state.trading_state_events {
        let actor = token.as_ref().map(|t| t.token_id.as_str());
        if let Err(err) = store
            .append(
                state_name(request.state),
                request.reason.as_deref(),
                actor,
                &state.replica_id,
                state.clock.now(),
            )
            .await
        {
            tracing::error!(error = %err, "appending the trading-state event failed");
            not_replicated = true;
        }
    }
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
    if not_replicated {
        // Applied here (a halt must bite even when replication fails), but the caller must know
        // the other replicas were not told.
        return failure(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorDetail::new(
                ErrorCode::ServiceUnavailable,
                "trading state changed on this replica only; other replicas were not told",
            )
            .with_context(json!({
                "reason": "trading_state_not_replicated",
                "state": state_name(request.state),
                "previous": previous,
                "applied_locally": true,
                "hint": "repeat the request to replicate it",
            })),
        );
    }
    success(TradingStateChange {
        state: request.state,
        previous,
    })
}

const EVENT_PAGE: u32 = 100;
/// Most event pages one call reads, so a burst of PUTs cannot hold a snapshotter tick.
const MAX_PAGES_PER_CALL: usize = 10;

/// True while this replica holds its own daily-loss or order-to-trade halt.
fn limit_halted(state: &AppState) -> bool {
    state.risk_engine.read(|e| {
        e.global_halt_cause()
            .is_some_and(tantra_risk::HaltCause::is_limit)
    })
}

/// Logs a state change another replica caused and appends it to the operator journal.
async fn record_remote_change(
    state: &AppState,
    previous: TradingState,
    to: TradingState,
    reason: Option<String>,
    origin: &str,
) {
    let at = state.clock.now();
    info!(from = ?previous, to = ?to, origin = %origin, "trading state changed by another replica");
    if let Some(path) = &state.operator_journal {
        let path = path.clone();
        let actor = format!("replica:{origin}");
        let _ = tokio::task::spawn_blocking(move || {
            tantra_runtime_engine::runtime::operator_journal::record_change(
                &path,
                at,
                previous,
                to,
                reason.as_deref(),
                Some(actor.as_str()),
            );
        })
        .await;
    }
}

fn state_name(state: TradingState) -> &'static str {
    match state {
        TradingState::Active => "active",
        TradingState::Reducing => "reducing",
        TradingState::Halted => "halted",
    }
}

fn parse_state(name: &str) -> Option<TradingState> {
    match name {
        "active" => Some(TradingState::Active),
        "reducing" => Some(TradingState::Reducing),
        "halted" => Some(TradingState::Halted),
        _ => None,
    }
}

/// Starts the replica's cursor at the newest event, so older events are never replayed.
/// A no-op without an event store.
///
/// # Errors
/// The store failed.
pub async fn init_trading_state_cursor(
    state: &AppState,
) -> Result<(), TradingStateEventStoreError> {
    if let Some(store) = &state.trading_state_events {
        let latest = store.latest_id().await?;
        state.trading_state_cursor.store(latest, Ordering::SeqCst);
    }
    Ok(())
}

/// Applies the trading-state events other replicas wrote since the cursor; returns how many
/// changed this replica. A store error is logged and leaves the cursor for the next call.
pub async fn apply_remote_trading_state(state: &AppState) -> usize {
    let Some(store) = &state.trading_state_events else {
        return 0;
    };
    let mut applied = 0;
    for _ in 0..MAX_PAGES_PER_CALL {
        let cursor = state.trading_state_cursor.load(Ordering::SeqCst);
        let page = match store.after(cursor, EVENT_PAGE).await {
            Ok(page) => page,
            Err(err) => {
                tracing::warn!(error = %err, "reading trading-state events failed");
                return applied;
            }
        };
        let full = page.len() >= EVENT_PAGE as usize;
        for event in page {
            state.trading_state_cursor.store(event.id, Ordering::SeqCst);
            if event.origin == *state.replica_id {
                continue;
            }
            let Some(to) = parse_state(&event.state) else {
                tracing::warn!(id = event.id, state = %event.state, "unknown trading state in event");
                continue;
            };
            // Limits are counted per replica (gap 0064). While this replica holds its own limit
            // halt, another replica's change is deferred, not applied: a remote halt would turn
            // the limit halt into an operator halt that a later remote resume could lift with
            // the loss still breached. The newest deferred intent applies once the halt lifts.
            if limit_halted(state) {
                info!(id = event.id, to = ?to, origin = %event.origin, "remote trading-state change deferred: local limit halt");
                *state
                    .pending_remote_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some((to, event.reason.clone(), event.origin.clone()));
                continue;
            }
            let operator = tantra_risk::OperatorId::new(format!("replica:{}", event.origin))
                .unwrap_or_else(|_| tantra_risk::OperatorId::service("replica-sync"));
            let Ok((previous, changed)) =
                state.apply_trading_state(to, event.reason.as_deref(), &operator, false)
            else {
                tracing::warn!(id = event.id, origin = %event.origin, "remote trading-state change refused: limit halt in force");
                continue;
            };
            if !changed {
                continue;
            }
            applied += 1;
            record_remote_change(state, previous, to, event.reason.clone(), &event.origin).await;
        }
        if !full {
            return applied;
        }
    }
    applied
}

/// Applies the remote intent deferred behind this replica's limit halt once that halt has
/// lifted (for example by the IST day rolling over); returns whether the state changed.
pub async fn apply_pending_remote_trading_state(state: &AppState) -> bool {
    if limit_halted(state) {
        return false;
    }
    let pending = state
        .pending_remote_state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    let Some((to, reason, origin)) = pending else {
        return false;
    };
    let operator = tantra_risk::OperatorId::new(format!("replica:{origin}"))
        .unwrap_or_else(|_| tantra_risk::OperatorId::service("replica-sync"));
    let Ok((previous, changed)) =
        state.apply_trading_state(to, reason.as_deref(), &operator, false)
    else {
        tracing::warn!(origin = %origin, "deferred remote trading-state change refused: limit halt in force");
        return false;
    };
    if changed {
        record_remote_change(state, previous, to, reason, &origin).await;
    }
    changed
}

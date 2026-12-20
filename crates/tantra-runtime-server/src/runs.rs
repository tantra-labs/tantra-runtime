//! The run routes (ADR 0017 decision 7): `POST /backtests`, `GET /backtests/{id}`, the two
//! journal routes. Every call into the blocking run service or store goes through
//! `spawn_blocking`; an id is validated by the store (`RunId::parse`) before any registry or
//! filesystem access.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::response::Response;
use serde_json::json;
use tantra_runtime_api::{BacktestRequest, RunKind, SweepRequest, TradesResponse};
use tantra_runtime_api::{ErrorCode, ErrorDetail};

use crate::caller::RunAccess;
use crate::market::{error, success};
use crate::{ApiJson, AppState};
use tantra_runtime_engine::runtime::registry::StrategyRegistry;
use tantra_runtime_engine::runtime::service::resolve_strategy;
use tantra_runtime_engine::runtime::trades::trades_from_journal;

fn respond<T: serde::Serialize>(result: Result<T, ErrorDetail>) -> Response {
    match result {
        Ok(data) => success(data),
        Err(detail) => error(detail),
    }
}

fn not_found() -> ErrorDetail {
    ErrorDetail::new(ErrorCode::NotFound, "run not found")
}

/// Loads run `id` only if `access` may see it; a foreign run answers exactly like a missing one.
fn load_visible(
    runs: &tantra_runtime_engine::runtime::service::RunService,
    access: &RunAccess,
    id: &str,
    kind: Option<RunKind>,
) -> Result<tantra_runtime_api::RunManifest, ErrorDetail> {
    let store = runs.store();
    let manifest = match kind {
        Some(kind) => store.load(id, kind)?,
        None => store.load_any(id)?,
    };
    if access.can_see(&manifest) {
        Ok(manifest)
    } else {
        Err(not_found())
    }
}

/// Runs blocking work off the async runtime; a panicking task is an `internal_error`.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ErrorDetail> + Send + 'static,
) -> Result<T, ErrorDetail> {
    tokio::task::spawn_blocking(work).await.unwrap_or_else(|_| {
        Err(
            ErrorDetail::new(ErrorCode::InternalError, "run task failed")
                .with_context(json!({"reason": "panic"})),
        )
    })
}

/// `POST /backtests`.
pub(crate) async fn post_backtests(
    State(state): State<Arc<AppState>>,
    access: RunAccess,
    ApiJson(request): ApiJson<BacktestRequest>,
) -> Response {
    submit_backtest_for(state, access.owner, request).await
}

/// Submits a backtest for `owner` (shared by the route and the in-process MCP port).
pub(crate) async fn submit_backtest_for(
    state: Arc<AppState>,
    owner: String,
    request: BacktestRequest,
) -> Response {
    let Some(runs) = state.runs.clone() else {
        // Nothing can run, but a bad request is still a 422 first.
        let checked = request.resolve().and_then(|r| {
            resolve_strategy(
                &state.strategies,
                &owner,
                &StrategyRegistry::builtin(),
                &r.strategy,
                &r.universe,
                &r.bar_spec,
            )
        });
        return match checked {
            Err(detail) => error(detail),
            Ok(_) => error(
                ErrorDetail::new(
                    ErrorCode::ServiceUnavailable,
                    "no journals directory is configured",
                )
                .with_context(json!({"reason": "no_journals_dir"})),
            ),
        };
    };
    respond(blocking(move || runs.submit_backtest(&owner, &request)).await)
}

/// `GET /backtests/{id}`.
pub(crate) async fn get_backtest_by_id(
    State(state): State<Arc<AppState>>,
    access: RunAccess,
    Path(id): Path<String>,
) -> Response {
    let Some(runs) = state.runs.clone() else {
        return respond::<()>(Err(not_found()));
    };
    respond(
        blocking(move || {
            load_visible(&runs, &access, &id, Some(RunKind::Backtest))?
                .to_backtest_response()
                .ok_or_else(not_found)
        })
        .await,
    )
}

/// `GET /backtests/{id}/journal`.
pub(crate) async fn get_backtest_journal(
    State(state): State<Arc<AppState>>,
    access: RunAccess,
    Path(id): Path<String>,
) -> Response {
    journal(state, access, id, Some(RunKind::Backtest)).await
}

async fn journal(
    state: Arc<AppState>,
    access: RunAccess,
    id: String,
    kind: Option<RunKind>,
) -> Response {
    let Some(runs) = state.runs.clone() else {
        return respond::<()>(Err(not_found()));
    };
    let currency = state.account_currency;
    respond(
        blocking(move || {
            let store = runs.store();
            let manifest = load_visible(&runs, &access, &id, kind)?;
            if manifest.kind == RunKind::Sweep {
                return Err(ErrorDetail::new(
                    ErrorCode::ValidationInvalidRequest,
                    "a sweep has one journal per trial, not one for the run",
                )
                .with_context(json!({"reason": "sweep_journal_per_trial"})));
            }
            let records = store.read_journal(&id, manifest.kind)?;
            trades_from_journal(&records, currency).map(|trades| TradesResponse { trades })
        })
        .await,
    )
}

/// `GET /sweeps/{id}/journal` - returns 422 as sweeps have per-trial journals.
pub(crate) async fn get_sweep_journal(
    State(state): State<Arc<AppState>>,
    access: RunAccess,
    Path(id): Path<String>,
) -> Response {
    let Some(runs) = state.runs.clone() else {
        return respond::<()>(Err(not_found()));
    };
    let _currency = state.account_currency;
    respond::<()>(
        blocking(move || {
            let _manifest = load_visible(&runs, &access, &id, Some(RunKind::Sweep))?;
            // Sweeps don't have a single journal - they have per-trial journals
            Err(ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                "a sweep has one journal per trial, not one for the run",
            )
            .with_context(json!({"reason": "sweep_journal_per_trial"})))
        })
        .await,
    )
}

/// `POST /sweeps`.
pub(crate) async fn post_sweeps(
    State(state): State<Arc<AppState>>,
    access: RunAccess,
    ApiJson(request): ApiJson<SweepRequest>,
) -> Response {
    submit_sweep_for(state, access.owner, request).await
}

/// Submits a sweep for `owner` (shared by the route and the in-process MCP port).
pub(crate) async fn submit_sweep_for(
    state: Arc<AppState>,
    owner: String,
    request: SweepRequest,
) -> Response {
    let Some(runs) = state.runs.clone() else {
        // Nothing can run, but a bad request is still a 422 first.
        let checked = request.resolve().and_then(|r| {
            resolve_strategy(
                &state.strategies,
                &owner,
                &StrategyRegistry::builtin(),
                &r.strategy,
                &r.universe,
                &r.bar_spec,
            )
        });
        return match checked {
            Err(detail) => error(detail),
            Ok(_) => error(
                ErrorDetail::new(
                    ErrorCode::ServiceUnavailable,
                    "no journals directory is configured",
                )
                .with_context(json!({"reason": "no_journals_dir"})),
            ),
        };
    };
    respond(blocking(move || runs.submit_sweep(&owner, &request)).await)
}

/// `GET /sweeps/{id}`.
pub(crate) async fn get_sweep_by_id(
    State(state): State<Arc<AppState>>,
    access: RunAccess,
    Path(id): Path<String>,
) -> Response {
    let Some(runs) = state.runs.clone() else {
        return respond::<()>(Err(not_found()));
    };
    respond(
        blocking(move || {
            load_visible(&runs, &access, &id, Some(RunKind::Sweep))?
                .to_sweep_response()
                .ok_or_else(not_found)
        })
        .await,
    )
}

/// `GET /backtests`.
pub(crate) async fn get_backtests(
    State(state): State<Arc<AppState>>,
    access: RunAccess,
) -> Response {
    let Some(runs) = state.runs.clone() else {
        return success(Vec::<tantra_runtime_api::RunManifest>::new());
    };
    respond(
        blocking(move || {
            let all = runs.store().list();
            let backtests: Vec<_> = all
                .into_iter()
                .filter(|m| m.kind == RunKind::Backtest && access.can_see(m))
                .collect();
            Ok(backtests)
        })
        .await,
    )
}

/// `GET /sweeps`.
pub(crate) async fn get_sweeps(State(state): State<Arc<AppState>>, access: RunAccess) -> Response {
    let Some(runs) = state.runs.clone() else {
        return success(Vec::<tantra_runtime_api::RunManifest>::new());
    };
    respond(
        blocking(move || {
            let all = runs.store().list();
            let sweeps: Vec<_> = all
                .into_iter()
                .filter(|m| m.kind == RunKind::Sweep && access.can_see(m))
                .collect();
            Ok(sweeps)
        })
        .await,
    )
}

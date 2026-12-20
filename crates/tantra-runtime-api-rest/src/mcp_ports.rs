//! In-process MCP ports for the indicator library and run jobs
//! (`tantra-runtime/docs/gaps/0045` item 3).
//!
//! Mirrors [`crate::strategy_loop::RuntimeStrategyLoopPort`]: each method serde-converts the
//! agent DTO to the runtime handler's type and calls the handler directly, so the MCP server
//! at `/api/v2/mcp` needs no HTTP hop. The agent adapters send these DTOs as the wire body or
//! query, so the serde round trip is wire-compatible.

use std::sync::{Arc, OnceLock, Weak};

use axum::extract::{Path, State};
use serde_json::Value;
use tantra_agent_core::library::{
    DescribeFormat, IndicatorComputeRequest as AgentComputeRequest, IndicatorLibraryPort,
    LibraryDescribeRequest, LibraryPortError, LibrarySearchRequest,
    SignalStudyRequest as AgentSignalStudyRequest,
};
use tantra_agent_core::run_jobs::{
    BacktestJobRequest, RunJobPort, SweepJobRequest, validate_run_id,
};
use tantra_agent_core::strategy_loop::{StrategyLoopPortError, StrategyLoopPortErrorKind};
use tantra_runtime_api::{BacktestRequest, SweepRequest};

use crate::caller::{Caller, RunAccess};
use crate::library_routes::{
    IndicatorComputeRequest, LibraryDescribeQuery, LibrarySearchQuery, SignalStudyRequest,
    get_entries, get_entry, post_compute, post_signal_study,
};
use crate::market::ApiQuery;
use crate::strategy_loop::RuntimeStrategyLoopPort as Helpers;
use crate::{ApiJson, AppState};

fn bound_state(
    cell: &OnceLock<Weak<AppState>>,
    what: &str,
) -> Result<Arc<AppState>, StrategyLoopPortError> {
    cell.get().and_then(Weak::upgrade).ok_or_else(|| {
        StrategyLoopPortError::unavailable(format!("{what} not bound to a running server"))
    })
}

fn to_library_error(e: StrategyLoopPortError) -> LibraryPortError {
    match e.kind {
        StrategyLoopPortErrorKind::Unavailable => LibraryPortError::unavailable(e.message),
        StrategyLoopPortErrorKind::InvalidRequest => LibraryPortError::invalid_request(e.message),
        StrategyLoopPortErrorKind::NotFound => LibraryPortError::not_found(e.message),
        StrategyLoopPortErrorKind::Busy => LibraryPortError::busy(e.message),
        StrategyLoopPortErrorKind::Timeout => LibraryPortError::timeout(e.message),
        StrategyLoopPortErrorKind::Upstream => LibraryPortError::upstream(e.message),
    }
}

fn caller() -> Caller {
    Caller(tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID.to_string())
}

/// In-process [`IndicatorLibraryPort`] over the `/studies/library/*`, `/studies/indicators/compute`
/// and `/studies/signal-study` handlers (gap 0045 item 3). Holds the same weak, late-bound
/// `AppState` cell as the strategy-loop port to avoid a reference cycle.
pub(crate) struct RuntimeLibraryPort {
    state: Arc<OnceLock<Weak<AppState>>>,
}

impl RuntimeLibraryPort {
    /// Creates a port over a late-bound state cell.
    pub(crate) fn new(cell: Arc<OnceLock<Weak<AppState>>>) -> Self {
        Self { state: cell }
    }

    fn state(&self) -> Result<Arc<AppState>, LibraryPortError> {
        bound_state(&self.state, "indicator library").map_err(to_library_error)
    }
}

#[async_trait::async_trait]
impl IndicatorLibraryPort for RuntimeLibraryPort {
    async fn search(&self, request: LibrarySearchRequest) -> Result<Value, LibraryPortError> {
        let state = self.state()?;
        let q: LibrarySearchQuery = Helpers::convert(&request).map_err(to_library_error)?;
        Helpers::unwrap_response(get_entries(caller(), State(state), ApiQuery(q)).await)
            .await
            .map_err(to_library_error)
    }

    async fn describe(&self, request: LibraryDescribeRequest) -> Result<Value, LibraryPortError> {
        let state = self.state()?;
        let format = match request.format {
            DescribeFormat::Markdown => "markdown",
            DescribeFormat::Json => "json",
        };
        let q = LibraryDescribeQuery {
            format: Some(format.to_owned()),
        };
        Helpers::unwrap_response(
            get_entry(caller(), State(state), Path(request.id), ApiQuery(q)).await,
        )
        .await
        .map_err(to_library_error)
    }

    async fn compute(&self, request: AgentComputeRequest) -> Result<Value, LibraryPortError> {
        let state = self.state()?;
        let rt: IndicatorComputeRequest = Helpers::convert(&request).map_err(to_library_error)?;
        Helpers::unwrap_response(post_compute(caller(), State(state), ApiJson(rt)).await)
            .await
            .map_err(to_library_error)
    }

    async fn signal_study(
        &self,
        request: AgentSignalStudyRequest,
    ) -> Result<Value, LibraryPortError> {
        let state = self.state()?;
        let rt: SignalStudyRequest = Helpers::convert(&request).map_err(to_library_error)?;
        Helpers::unwrap_response(post_signal_study(caller(), State(state), ApiJson(rt)).await)
            .await
            .map_err(to_library_error)
    }
}

/// In-process [`RunJobPort`] over the `/backtests` and `/sweeps` handlers (gap 0045 item 3).
/// Answers `unavailable` when the runtime has no run service configured.
///
/// Runs are caller-scoped (gap 0018): the MCP request's authenticated caller (a task-local set
/// by `post_mcp`) owns submissions and is the only non-admin reader. With no caller bound the
/// port fails closed.
pub(crate) struct RuntimeRunJobPort {
    state: Arc<OnceLock<Weak<AppState>>>,
}

impl RuntimeRunJobPort {
    /// Creates a port over a late-bound state cell.
    pub(crate) fn new(cell: Arc<OnceLock<Weak<AppState>>>) -> Self {
        Self { state: cell }
    }

    fn state(&self) -> Result<Arc<AppState>, StrategyLoopPortError> {
        bound_state(&self.state, "run jobs")
    }
}

fn run_access() -> Result<RunAccess, StrategyLoopPortError> {
    crate::mcp_route::MCP_CALLER
        .try_with(|c| RunAccess::owner(c.clone()))
        .map_err(|_| StrategyLoopPortError::unavailable("no authenticated MCP caller bound"))
}

#[async_trait::async_trait]
impl RunJobPort for RuntimeRunJobPort {
    async fn submit_backtest(
        &self,
        req: BacktestJobRequest,
    ) -> Result<Value, StrategyLoopPortError> {
        let state = self.state()?;
        let access = run_access()?;
        let rt: BacktestRequest = Helpers::convert(&req)?;
        Helpers::unwrap_response(crate::runs::submit_backtest_for(state, access.owner, rt).await)
            .await
    }

    async fn backtest_status(&self, run_id: &str) -> Result<Value, StrategyLoopPortError> {
        validate_run_id(run_id)?;
        let state = self.state()?;
        let access = run_access()?;
        Helpers::unwrap_response(
            crate::runs::get_backtest_by_id(State(state), access, Path(run_id.to_owned())).await,
        )
        .await
    }

    async fn submit_sweep(&self, req: SweepJobRequest) -> Result<Value, StrategyLoopPortError> {
        let state = self.state()?;
        let access = run_access()?;
        let rt: SweepRequest = Helpers::convert(&req)?;
        Helpers::unwrap_response(crate::runs::submit_sweep_for(state, access.owner, rt).await).await
    }

    async fn sweep_status(&self, job_id: &str) -> Result<Value, StrategyLoopPortError> {
        validate_run_id(job_id)?;
        let state = self.state()?;
        let access = run_access()?;
        Helpers::unwrap_response(
            crate::runs::get_sweep_by_id(State(state), access, Path(job_id.to_owned())).await,
        )
        .await
    }
}

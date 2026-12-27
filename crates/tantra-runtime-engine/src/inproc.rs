//! HTTP-free in-process dispatcher for `/api/v2` requests (`tantra-ffi-py`).
//!
//! Dispatches `GET /api/v2/health`, backtest/sweep lifecycle routes, and
//! strategy verification directly against [`RunService`], [`BacktestExecutor`],
//! and `tantra-runtime-api` DTOs without any HTTP server, `axum`, `tower`, or
//! `http` dependency.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context;
use serde::Serialize;
use serde_json::json;
use tantra_core::{BarReader, Currency, PortError, Timeframe};
use tantra_market_store::ManifestResolver;
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits, SharedRiskEngine};
use tantra_runtime_api::{
    ApiResponse, BacktestRequest, ErrorCode, ErrorDetail, ResponseEnvelope, RunKind, SweepRequest,
    TradesResponse, VerifyStrategyRequest,
};

use crate::portfolio::profile_store::DEFAULT_USER_ID;
use crate::runtime::caller_strategies::CallerStrategies;
use crate::runtime::catalog::{CATALOG_DIR, load_catalog, load_lakehouse_v3};
use crate::runtime::executor::BacktestExecutor;
use crate::runtime::market_feed::DatasetReader;
use crate::runtime::market_feed::ports::{
    BarReader as FeedBarReader, BarRequest, PortError as FeedPortError,
};
use crate::runtime::market_feed::wire::{BarAggregation, BarSpecification, PriceType, UnixNanos};
use crate::runtime::registry::StrategyRegistry;
use crate::runtime::run_store::RunStore;
use crate::runtime::service::{RunService, RunServiceConfig, ShutdownReport};
use crate::runtime::trades::trades_from_journal;

/// Configuration for [`InprocDispatcher`].
#[derive(Clone, Debug, Default)]
pub struct InprocConfig {
    /// Root directory containing Parquet files, a `catalog/` tree, or a Lakehouse v3 layout.
    pub data_dir: PathBuf,
    /// Directory for persisted run manifests and journals; defaults to `{data_dir}/journals`.
    pub journals_dir: Option<PathBuf>,
    /// Optional profiles directory (reserved for parity with `ServeConfig`).
    pub profiles_dir: Option<PathBuf>,
    /// Optional portfolios directory (reserved for parity with `ServeConfig`).
    pub portfolios_dir: Option<PathBuf>,
    /// Optional bearer-token file (reserved for parity with `ServeConfig`).
    pub tokens_file: Option<PathBuf>,
}

impl InprocConfig {
    /// Creates an [`InprocConfig`] rooted at `data_dir`.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            ..Default::default()
        }
    }
}

/// HTTP-free `/api/v2` request dispatcher for in-process embedders.
pub struct InprocDispatcher {
    runs: Arc<RunService>,
    strategies: Arc<CallerStrategies>,
    risk_engine: SharedRiskEngine,
    account_currency: Currency,
}

impl InprocDispatcher {
    /// Loads market data from `config.data_dir` and starts the in-process [`RunService`].
    pub fn new(config: &InprocConfig) -> anyhow::Result<Self> {
        let (feed_bars, commit) = load_bars(&config.data_dir)
            .with_context(|| format!("loading data directory {}", config.data_dir.display()))?;
        let sync_bars: Arc<dyn BarReader + Send + Sync> =
            Arc::new(SyncBarReader { inner: feed_bars });
        let registry = StrategyRegistry::builtin();
        let strategies = Arc::new(CallerStrategies::default());

        let mut executor = BacktestExecutor::new(sync_bars, registry.clone());
        if has_lakehouse_v3(&config.data_dir) || has_catalog(&config.data_dir) {
            executor = executor.with_catalog_root(&config.data_dir);
        }
        if let Some(commit) = commit {
            executor = executor.with_default_commit(commit);
        }
        let account_currency = executor
            .account_currency()
            .map_err(|e| anyhow::anyhow!("{}", e.message))?;

        let journals_dir = config
            .journals_dir
            .clone()
            .unwrap_or_else(|| config.data_dir.join("journals"));
        let runs = Arc::new(RunService::start(
            Arc::new(RunStore::system(journals_dir)),
            Arc::new(executor),
            strategies.clone(),
            registry,
            RunServiceConfig::default(),
        ));

        Ok(Self {
            runs,
            strategies,
            risk_engine: SharedRiskEngine::new(RiskEngine::new(
                RiskLimits::default(),
                OtrConfig::default(),
            )),
            account_currency,
        })
    }

    /// Dispatches one `/api/v2/...` request and returns `(http_status, json_body_bytes)`.
    pub async fn dispatch(
        &self,
        method: &str,
        path: &str,
        _headers: &[(String, String)],
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        let path_only = path.split('?').next().unwrap_or(path);
        let Some(sub) = path_only.strip_prefix("/api/v2") else {
            return respond_err(ErrorDetail::new(
                ErrorCode::NotFound,
                format!("route not found: {method} {path_only}"),
            ));
        };

        match (method, sub) {
            ("GET", "/health") => respond_ok(json!({
                "status": "ok",
                "library": "disabled",
                "risk": self.risk_engine.status(),
                "risk_persistence": "disabled",
            })),
            ("POST", "/backtests") => {
                let request: BacktestRequest = match serde_json::from_slice(body) {
                    Ok(r) => r,
                    Err(e) => {
                        return respond_err(ErrorDetail::new(
                            ErrorCode::ValidationInvalidRequest,
                            format!("invalid JSON body: {e}"),
                        ));
                    }
                };
                let runs = Arc::clone(&self.runs);
                respond_result(
                    blocking(move || runs.submit_backtest(DEFAULT_USER_ID, &request)).await,
                )
            }
            ("GET", "/backtests") => {
                let runs = Arc::clone(&self.runs);
                respond_result(
                    blocking(move || {
                        let all = runs.store().list();
                        let backtests: Vec<_> = all
                            .into_iter()
                            .filter(|m| m.owner == DEFAULT_USER_ID)
                            .filter_map(|m| m.to_backtest_response())
                            .collect();
                        Ok(backtests)
                    })
                    .await,
                )
            }
            ("POST", "/sweeps") => {
                let request: SweepRequest = match serde_json::from_slice(body) {
                    Ok(r) => r,
                    Err(e) => {
                        return respond_err(ErrorDetail::new(
                            ErrorCode::ValidationInvalidRequest,
                            format!("invalid JSON body: {e}"),
                        ));
                    }
                };
                let runs = Arc::clone(&self.runs);
                respond_result(blocking(move || runs.submit_sweep(DEFAULT_USER_ID, &request)).await)
            }
            ("GET", "/strategies") => {
                let mut list = self
                    .strategies
                    .with(DEFAULT_USER_ID, |c| tantra_runtime_api::list_strategies(c));
                list.builtin = StrategyRegistry::builtin().builtin_dtos();
                respond_ok(list)
            }
            ("POST", "/strategies/verify") => {
                let request: VerifyStrategyRequest = match serde_json::from_slice(body) {
                    Ok(r) => r,
                    Err(e) => {
                        return respond_err(ErrorDetail::new(
                            ErrorCode::ValidationInvalidRequest,
                            format!("invalid JSON body: {e}"),
                        ));
                    }
                };
                respond_result(tantra_runtime_api::verify_strategy(request))
            }
            ("GET", rest) => self.dispatch_get_dynamic(rest).await,
            _ => respond_err(ErrorDetail::new(
                ErrorCode::NotFound,
                format!("route not found: {method} {path_only}"),
            )),
        }
    }

    async fn dispatch_get_dynamic(&self, sub: &str) -> (u16, Vec<u8>) {
        if let Some(id) = sub.strip_prefix("/backtests/") {
            if let Some(id) = id.strip_suffix("/journal") {
                if !id.is_empty() && !id.contains('/') {
                    let id = id.to_owned();
                    let runs = Arc::clone(&self.runs);
                    let currency = self.account_currency;
                    return respond_result(
                        blocking(move || {
                            let store = runs.store();
                            let manifest = store.load(&id, RunKind::Backtest)?;
                            if manifest.owner != DEFAULT_USER_ID {
                                return Err(ErrorDetail::new(ErrorCode::NotFound, "run not found"));
                            }
                            let records = store.read_journal(&id, RunKind::Backtest)?;
                            trades_from_journal(&records, currency)
                                .map(|trades| TradesResponse { trades })
                        })
                        .await,
                    );
                }
            } else if !id.is_empty() && !id.contains('/') {
                let id = id.to_owned();
                let runs = Arc::clone(&self.runs);
                return respond_result(
                    blocking(move || {
                        let manifest = runs.store().load(&id, RunKind::Backtest)?;
                        if manifest.owner != DEFAULT_USER_ID {
                            return Err(ErrorDetail::new(ErrorCode::NotFound, "run not found"));
                        }
                        manifest
                            .to_backtest_response()
                            .ok_or_else(|| ErrorDetail::new(ErrorCode::NotFound, "run not found"))
                    })
                    .await,
                );
            }
        } else if let Some(id) = sub.strip_prefix("/sweeps/") {
            if let Some(id) = id.strip_suffix("/journal") {
                if !id.is_empty() && !id.contains('/') {
                    let id = id.to_owned();
                    let runs = Arc::clone(&self.runs);
                    return respond_result::<()>(
                        blocking(move || {
                            let manifest = runs.store().load(&id, RunKind::Sweep)?;
                            if manifest.owner != DEFAULT_USER_ID {
                                return Err(ErrorDetail::new(ErrorCode::NotFound, "run not found"));
                            }
                            Err(ErrorDetail::new(
                                ErrorCode::ValidationInvalidRequest,
                                "a sweep has one journal per trial, not one for the run",
                            )
                            .with_context(json!({"reason": "sweep_journal_per_trial"})))
                        })
                        .await,
                    );
                }
            } else if !id.is_empty() && !id.contains('/') {
                let id = id.to_owned();
                let runs = Arc::clone(&self.runs);
                return respond_result(
                    blocking(move || {
                        let manifest = runs.store().load(&id, RunKind::Sweep)?;
                        if manifest.owner != DEFAULT_USER_ID {
                            return Err(ErrorDetail::new(ErrorCode::NotFound, "run not found"));
                        }
                        manifest
                            .to_sweep_response()
                            .ok_or_else(|| ErrorDetail::new(ErrorCode::NotFound, "run not found"))
                    })
                    .await,
                );
            }
        }

        respond_err(ErrorDetail::new(
            ErrorCode::NotFound,
            format!("route not found: GET /api/v2{sub}"),
        ))
    }

    /// Gracefully shuts down the run service workers.
    pub fn shutdown(&self) -> ShutdownReport {
        self.runs.shutdown()
    }
}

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

fn respond_ok<T: Serialize>(data: T) -> (u16, Vec<u8>) {
    let env: ResponseEnvelope<T> = ApiResponse::success(data);
    match serde_json::to_vec(&env) {
        Ok(bytes) => (200, bytes),
        Err(e) => respond_err(ErrorDetail::new(
            ErrorCode::InternalError,
            format!("response serialization failed: {e}"),
        )),
    }
}

fn respond_err(detail: ErrorDetail) -> (u16, Vec<u8>) {
    let status = detail.code.http_status();
    let env: ResponseEnvelope<serde_json::Value> = ApiResponse::error(detail);
    let bytes = serde_json::to_vec(&env).unwrap_or_else(|_| {
        br#"{"error":{"code":"internal_error","message":"serialization failed"}}"#.to_vec()
    });
    (status, bytes)
}

fn respond_result<T: Serialize>(result: Result<T, ErrorDetail>) -> (u16, Vec<u8>) {
    match result {
        Ok(data) => respond_ok(data),
        Err(detail) => respond_err(detail),
    }
}

fn has_lakehouse_v3(root: &Path) -> bool {
    ManifestResolver::new(root).has_v3_layout()
}

fn has_catalog(root: &Path) -> bool {
    let catalog = root.join(CATALOG_DIR);
    let Ok(entries) = std::fs::read_dir(&catalog) else {
        return false;
    };
    entries
        .filter_map(Result::ok)
        .any(|entry| entry.path().is_dir() && !entry.file_name().to_string_lossy().starts_with('.'))
}

fn load_bars(
    data_dir: &Path,
) -> anyhow::Result<(
    Arc<dyn FeedBarReader>,
    Option<tantra_market_store::ManifestCommit>,
)> {
    if has_lakehouse_v3(data_dir) {
        let (bars, _listing, commit) = load_lakehouse_v3(data_dir, None)?;
        Ok((Arc::new(bars), commit))
    } else if has_catalog(data_dir) {
        let (bars, _listing) = load_catalog(data_dir)?;
        Ok((Arc::new(bars), None))
    } else {
        let reader = DatasetReader::from_parquet_dir(data_dir)?;
        Ok((Arc::new(reader), None))
    }
}

struct SyncBarReader {
    inner: Arc<dyn FeedBarReader>,
}

impl BarReader for SyncBarReader {
    fn read_bars(
        &self,
        req: &tantra_core::BarRequest,
    ) -> tantra_core::PortResult<Vec<tantra_core::Bar>> {
        let feed_req = BarRequest::new(
            req.instrument.clone(),
            to_feed_spec(req.timeframe),
            Some(UnixNanos::from_datetime(req.from)),
            Some(UnixNanos::from_datetime(req.to)),
        )
        .map_err(feed_port_error)?;
        let bars = futures::executor::block_on(self.inner.read_bars(&feed_req))
            .map_err(feed_port_error)?;
        Ok(bars)
    }
}

fn to_feed_spec(timeframe: Timeframe) -> BarSpecification {
    let (step, aggregation) = match timeframe {
        Timeframe::M1 => (1, BarAggregation::Minute),
        Timeframe::M5 => (5, BarAggregation::Minute),
        Timeframe::M15 => (15, BarAggregation::Minute),
        Timeframe::M30 => (30, BarAggregation::Minute),
        Timeframe::H1 => (1, BarAggregation::Hour),
        Timeframe::H2 => (2, BarAggregation::Hour),
        Timeframe::H4 => (4, BarAggregation::Hour),
        Timeframe::D1 => (1, BarAggregation::Day),
        Timeframe::W1 => (1, BarAggregation::Week),
        Timeframe::Month1 => (1, BarAggregation::Month),
    };
    BarSpecification::new(step, aggregation, PriceType::Last)
}

fn feed_port_error(e: FeedPortError) -> PortError {
    match e {
        FeedPortError::Unsupported(msg) => PortError::Unsupported(msg),
        FeedPortError::Internal(msg) => PortError::CalculationFailed(msg),
        FeedPortError::Terminal(msg) => PortError::ConnectionFailed(msg),
    }
}

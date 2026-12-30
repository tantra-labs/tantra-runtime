#![deny(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]
#![deny(unsafe_code)]

//! REST API server for Tantra platform using axum.
//!
//! Serves the API under `/api/v2` only (design 0006 R5); the Swagger UI lives at `/docs`.
//! Any other path is a 404 envelope.
//! All responses are wrapped in the versioned envelope from `tantra-api`.

use crate::auth::AuthRouterExt;
use axum::http::{HeaderName, HeaderValue, Method};
use axum::{
    Router, async_trait,
    extract::{FromRequest, Request, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use std::sync::Arc;
use tantra_runtime_api::{ApiResponse, ErrorCode, ErrorDetail};
use tower_http::{
    compression::CompressionLayer,
    cors::{AllowOrigin, CorsLayer},
    trace::TraceLayer,
};

pub mod alerts;
mod alerts_ports;
mod alerts_routes;
mod auth;
mod bar_pump;
pub mod bootstrap;
mod caller;
pub use tantra_runtime_engine::chat::{
    chat_adapters, chat_alerts, chat_calendar, chat_content, chat_fund, chat_fundamental, chat_ipo,
    chat_market, chat_strategy_store, chat_tax, chat_trade,
};
pub use tantra_runtime_engine::exec::chat_portfolio;
pub use tantra_runtime_engine::runtime::caller_strategies::CallerStrategies;
pub use tantra_runtime_engine::runtime::{
    clock, library_client, market_feed, quant_adapters, ticks_file,
};
pub mod approvals;
pub mod audit_cli;
pub mod audit_maintenance;
pub mod chat;
pub mod chat_threads;
mod derivatives_lab;
mod dispatch;
pub mod dossier_sink;
pub mod dossiers;
mod experimental_analysis;
mod fees;
mod ingest;
mod library_routes;
pub mod limits;
pub mod live_routing;
mod market;
mod mcp_ports;
mod mcp_route;
pub mod openapi;
mod options_chain;
pub mod order_persistence;
pub mod orders;
pub mod paper_fill_writer;
pub mod paper_serve;
mod portfolio;
mod probes;
mod profile;
mod reports;
pub mod retention;
pub mod risk_persistence;
pub mod risk_reference;
mod route_table;
pub mod routes;
mod runs;
mod screener;
pub mod serve_config;
pub mod specialists;
mod state;
mod strategy_loop;
mod stream;
mod streams;
mod tool_runtime;
mod trade_journal;
pub mod trade_journal_writer;
pub mod trade_plan;
pub mod trader_loop;
mod trading_state;
mod universes;
pub mod v2;
mod v2_canonical;

pub use auth::{
    AuthAuditVerification, AuthAuditVerifyError, AuthConfig, AuthLayer,
    DEFAULT_AUTH_AUDIT_MAX_BYTES, FileTokenStore, JwtClaims, JwtConfig, RouteScope, TokenInfo,
    scope_for, unscoped_routes, verify_auth_audit_log,
};
pub use bar_pump::BarPumpReport;
pub use bootstrap::{
    ALLOW_INSECURE_BIND_ENV, EgressServeConfig, LeaseServeConfig, LiveAccountServeConfig,
    LiveBrokerKind, LiveExecutionHandle, PreparedServer, ServeAuditConfig, ServeAuthConfig,
    ServeConfig, ServeExtrasConfig, ServeFillConfig, ServeIngestConfig, ServeLiveConfig,
    ServeOrdersConfig, ServeOutcome, ServeRiskConfig, ServeRunsConfig, ServeTelemetryConfig,
    StartupError, TickSource, allow_insecure_bind_from_env, build_live_execution_config,
    build_live_execution_config_with, load_risk_limits, parse_allow_insecure_bind_flag,
    parse_fill_model, parse_trading_state, parse_trading_state_command, prepare_server,
    prepare_server_with_database, run_server_blocking, to_api_trading_state,
    validate_bind_security,
};
pub use chat::{
    ChatAttachmentInput, ChatClientMessage, ChatRuntime, LlmProviderRegistry, acp_ws_handler,
    chat_scope_error, chat_scope_name, chat_ws_handler,
};
pub use chat_threads::{
    ChatThreadDetailDto, ChatThreadDto, ChatThreadMessageDto, ChatThreadsListDto,
    CreateChatThreadRequest, DeleteChatThreadResponse, PatchChatThreadRequest,
};
pub use dispatch::{DispatchError, build_target, dispatch, dispatch_stream};
pub use market::{ApiQuery, ApiQueryRejection, MAX_BAR_ROWS};
pub use mcp_route::{MAX_MCP_SESSIONS_PER_CALLER, McpSessions};
pub use orders::OrderLedger;
pub use route_table::{RouteEntry, RouteMeta, SchemaRegisterFn, brace_path};
pub use routes::{
    get_capabilities, get_health, get_orders, get_session_status, get_strategies, get_sweep_by_id,
    post_close_positions, post_orders, post_strategies, post_sweeps, post_verify_strategy,
};
pub use state::{
    AppState, DownloadedBars, LiveHealth, LoopSessionStore, MAX_BARS_PER_SERIES,
    MAX_DOWNLOADED_SERIES, OverlayBarReader,
};
pub use strategy_loop::RuntimeStrategyLoopPort;
pub use streams::get_backtest_events;
pub use tantra_runtime_api::JournalWriter;
pub use tantra_runtime_engine::exec::chat_portfolio::{
    CallerPortfolioReader, SessionBinding, SessionCallers,
};
pub use tantra_runtime_engine::portfolio::portfolio_risk::{HeldBook, held_book, signed_book};
pub use tantra_runtime_engine::portfolio::portfolio_risk_series::{
    MAX_RISK_HOLDINGS, RiskSeriesInput, annualized_return, compute_time_series_risk,
    sample_covariance,
};
pub use tantra_runtime_engine::portfolio::portfolio_store::{
    FilePortfolioStore, PortfolioImportReport,
};
pub use tantra_runtime_engine::portfolio::portfolio_valuation::value_document;
pub use tantra_runtime_engine::portfolio::profile_store::{
    DEFAULT_USER_ID, Module, Profile, ProfileError, ProfileStore, Source,
};
pub use tantra_runtime_engine::research::strategy_runner::RuntimeStrategyRunner;
pub use tantra_runtime_engine::runtime::approval::ApprovalQueue;
pub use tantra_runtime_engine::runtime::catalog::{
    CATALOG_DIR, CatalogBars, CatalogLoadError, load_catalog, load_lakehouse_v3,
};
pub use tantra_runtime_engine::runtime::dossier_store::FileDossierStore;
pub use tantra_runtime_engine::runtime::executor::BacktestExecutor;
pub use tantra_runtime_engine::runtime::journal::{
    FileJournalWriter, NdjsonJournal, recover_interrupted_runs,
};
pub use tantra_runtime_engine::runtime::registry::StrategyRegistry;
pub use tantra_runtime_engine::runtime::retention::{RetentionPolicy, evictions};
pub use tantra_runtime_engine::runtime::run_store::{
    OsEntropy, RecoveryReport, RunClock, RunEntropy, RunStore, SystemClock,
};
pub use tantra_runtime_engine::runtime::service::{
    DEFAULT_MAX_QUEUED, DEFAULT_SHUTDOWN_GRACE, RunService, RunServiceConfig, ShutdownReport,
};
pub use tantra_runtime_engine::runtime::ticks_file::{
    ParquetBarsSummary, equity_curve, import_ticks_ndjson, load_parquet_bars_summary,
    load_ticks_ndjson, pair_fills, parse_ticks_ndjson,
};
pub use tantra_runtime_persistence::portfolios::{
    PortfolioAccountRecord, PortfolioDocument, PortfolioError, PortfolioHeldPosition,
    PortfolioRepository, SqlxPortfolioStore,
};
pub use tool_runtime::{ToolRuntime, ToolRuntimeSettings};
pub use trading_state::{
    apply_pending_remote_trading_state, apply_remote_trading_state, init_trading_state_cursor,
};

/// Serialized OpenAPI 3.1 document (v2) for codegen file emission (`tantra schema --openapi`).
pub fn openapi_json() -> serde_json::Value {
    openapi::OpenApiDocument::openapi_json()
}

/// JSON body extractor whose rejections are the standard error envelope
/// (`validation_invalid_request`) rather than axum's plain-text message.
#[derive(Debug)]
pub struct ApiJson<T>(pub T);

/// Rejection of [`ApiJson`]: keeps axum's status, wraps its message in an envelope.
#[derive(Debug)]
pub struct ApiJsonRejection(JsonRejection);

impl IntoResponse for ApiJsonRejection {
    fn into_response(self) -> Response {
        let status = self.0.status();
        let detail = ErrorDetail::new(ErrorCode::ValidationInvalidRequest, self.0.body_text());
        (
            status,
            Json(ApiResponse::error::<serde_json::Value>(detail)),
        )
            .into_response()
    }
}

#[async_trait]
impl<S, T> FromRequest<S> for ApiJson<T>
where
    Json<T>: FromRequest<S, Rejection = JsonRejection>,
    S: Send + Sync,
{
    type Rejection = ApiJsonRejection;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        Json::<T>::from_request(req, state)
            .await
            .map(|Json(v)| Self(v))
            .map_err(ApiJsonRejection)
    }
}

/// Server configuration beyond the data: CORS allow-list, auth, and explicit insecure-bind override.
#[derive(Clone, Debug, Default)]
pub struct ApiConfig {
    cors_origins: Vec<HeaderValue>,
    /// Auth configuration; when `tokens_file` or `jwt_config` is `Some`, Bearer auth is enforced.
    pub auth: AuthConfig,
    /// Explicitly allow binding a non-loopback address without auth configured (`false` by default).
    pub allow_insecure_bind: bool,
    /// Concurrency, deadline and rate limits (gap 0019).
    pub limits: limits::RequestLimits,
}

impl ApiConfig {
    /// The allowed CORS origins; empty means CORS is off.
    pub fn cors_origins(&self) -> &[HeaderValue] {
        &self.cors_origins
    }

    /// Allows exactly these origins (e.g. `https://app.example`); an entry that cannot be a
    /// header value, or a bare `*`, is an error.
    pub fn with_cors_origins<I, S>(mut self, origins: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for origin in origins {
            let origin = origin.as_ref();
            if origin == "*" {
                return Err("cors origin '*' is not allowed; list explicit origins".to_owned());
            }
            let value = HeaderValue::from_str(origin)
                .map_err(|_| format!("cors origin {origin:?} is not a valid header value"))?;
            self.cors_origins.push(value);
        }
        Ok(self)
    }
}

/// Create the API router over an empty catalogue.
pub fn api_router() -> Router {
    api_router_with(AppState::default())
}

/// Create the API router serving `state`.
pub fn api_router_with(state: AppState) -> Router {
    build_router_with_store(state, &ApiConfig::default(), None)
}

/// Create the API router serving `state` under `config`.
///
/// # Errors
///
/// Returns [`StartupError::TokenFileLoad`] when `config.auth.tokens_file` cannot be read or
/// parsed instead of panicking.
pub fn api_router_with_config(state: AppState, config: &ApiConfig) -> Result<Router, StartupError> {
    let store = match config.auth.tokens_file.as_ref() {
        Some(f) => {
            Some(
                FileTokenStore::new(f.clone()).map_err(|e| StartupError::TokenFileLoad {
                    path: f.clone(),
                    reason: e.to_string(),
                })?,
            )
        }
        None => None,
    };
    Ok(build_router_with_store(state, config, store))
}

pub(crate) fn build_router_with_store(
    state: AppState,
    config: &ApiConfig,
    store: Option<FileTokenStore>,
) -> Router {
    build_router_with_store_and_auth(state, config, store).0
}

pub(crate) fn build_router_with_store_and_auth(
    state: AppState,
    config: &ApiConfig,
    store: Option<FileTokenStore>,
) -> (Router, Option<Arc<AuthLayer>>) {
    let clock = Arc::clone(&state.clock);
    let state = Arc::new(state);
    if let Some(chat) = state.chat.as_ref() {
        chat.bind_state(&state);
    }
    if let Some(tools) = state.tools.as_ref() {
        tools.bind_state(&state);
    }

    let (root_routes, _) = root_table().finish();

    let mut router = Router::new()
        .nest("/api/v2", v2::router())
        .merge(root_routes)
        .fallback(unknown_route)
        .method_not_allowed_fallback(unsupported_method)
        .with_state(state)
        .layer(CompressionLayer::new());

    if let Some(cors) = cors_layer(config) {
        router = router.layer(cors);
    }
    let router = router
        .layer(axum::middleware::from_fn_with_state(
            limits::LimitsState::new(config.limits),
            limits::request_limits,
        ))
        .layer(axum::middleware::from_fn(probes::request_id))
        .layer(TraceLayer::new_for_http());

    // Add auth middleware if configured
    if config.auth.is_enabled() {
        let audit_log_path = config.auth.audit_log_path.clone();
        let max_bytes = config
            .auth
            .audit_max_bytes
            .unwrap_or(auth::DEFAULT_AUTH_AUDIT_MAX_BYTES);
        let auth_layer = Arc::new(
            AuthLayer::from_parts_with_audit_options(
                store,
                audit_log_path,
                config.auth.jwt_config.clone(),
                auth::AUDIT_QUEUE,
                max_bytes,
            )
            .with_clock(clock),
        );
        (router.with_auth(Arc::clone(&auth_layer)), Some(auth_layer))
    } else {
        (router, None)
    }
}

/// Root-level documentation routes (GET only), shared by the router and [`served_routes`].
fn root_table() -> route_table::RouteTable {
    route_table::RouteTable::new_root()
        .get("/docs", openapi::get_swagger_ui, RouteScope::Public)
        .get("/swagger-ui", openapi::get_swagger_ui, RouteScope::Public)
        .get("/livez", probes::get_livez, RouteScope::Public)
        .get("/readyz", probes::get_readyz, RouteScope::Public)
        .get(
            "/metrics",
            probes::get_metrics,
            RouteScope::Required("admin"),
        )
}

/// The `/api/v2` route entries and the root documentation entries, each as registered.
pub(crate) fn registry_parts() -> (Vec<RouteEntry>, Vec<RouteEntry>) {
    (
        routes::manifest()
            .into_iter()
            .chain(library_routes::v2_only_manifest())
            .chain(chat_threads::v2_only_manifest())
            .chain(v2_canonical::v2_only_manifest())
            .chain(alerts_routes::v2_only_manifest())
            .chain(stream::v2_only_manifest())
            .collect(),
        root_table().finish().1,
    )
}

/// The route registry: every route the router serves with its auth scope and body cap
/// (design 0006 R1a). It is the single source of truth `scope_for` and the drift guards read.
/// Paths are relative to the version prefix, in the router's `:param` spelling.
pub fn route_registry() -> &'static [RouteEntry] {
    static REGISTRY: std::sync::OnceLock<Vec<RouteEntry>> = std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| {
        let (v2, root) = registry_parts();
        v2.into_iter().chain(root).collect()
    })
}

/// `(METHOD, full_path)` for every route the real router serves: the API routes under
/// `/api/v2` and the root documentation routes. The auth drift guard checks each of these has
/// a scope row (design 0006 R0).
pub fn served_routes() -> Vec<(String, String)> {
    let (v2, root) = registry_parts();
    let mut out: Vec<(String, String)> = v2
        .iter()
        .map(|e| (e.method.to_owned(), format!("/api/v2{}", e.path)))
        .collect();
    out.extend(
        root.iter()
            .map(|e| (e.method.to_owned(), e.path.to_owned())),
    );
    out
}

/// A fallback error answered as a v2 envelope: since design 0006 R5 `/api/v2` is the only API
/// version, so even a miss outside it (an old v1 or un-prefixed path) is described in v2.
fn versioned_failure(_uri: &axum::http::Uri, status: StatusCode, detail: ErrorDetail) -> Response {
    let mut body: tantra_runtime_api::ResponseEnvelope<serde_json::Value> =
        ApiResponse::error(detail);
    body.api_version = tantra_runtime_api::ApiVersion::from("v2");
    let mut res = (status, Json(body)).into_response();
    res.headers_mut().insert(
        HeaderName::from_static("x-tantra-version"),
        HeaderValue::from_static("2"),
    );
    res
}

/// An unknown route is a 404 `not_found` envelope, never an empty body.
async fn unknown_route(uri: axum::http::Uri) -> Response {
    versioned_failure(
        &uri,
        StatusCode::NOT_FOUND,
        ErrorDetail::new(
            ErrorCode::NotFound,
            format!("no such route: {}", uri.path()),
        ),
    )
}

/// A known path with a method it does not serve is a 405 `unsupported` envelope.
async fn unsupported_method(method: Method, uri: axum::http::Uri) -> Response {
    versioned_failure(
        &uri,
        StatusCode::METHOD_NOT_ALLOWED,
        ErrorDetail::new(
            ErrorCode::Unsupported,
            format!("{method} is not supported on {}", uri.path()),
        ),
    )
}

/// Returns `None` when `cors_origins` is empty (CORS middleware disabled; no `Access-Control-*`
/// headers are emitted). When explicit origins are configured, permits those origins, standard API
/// methods, `Content-Type`, and `Authorization` whenever auth is enabled.
fn cors_layer(config: &ApiConfig) -> Option<CorsLayer> {
    if config.cors_origins.is_empty() {
        return None;
    }
    let layer = CorsLayer::new()
        .allow_origin(AllowOrigin::list(config.cors_origins.clone()))
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ]);
    if config.auth.is_enabled() {
        Some(layer.allow_headers([
            axum::http::header::CONTENT_TYPE,
            axum::http::header::AUTHORIZATION,
        ]))
    } else {
        Some(layer.allow_headers([axum::http::header::CONTENT_TYPE]))
    }
}

/// Serves [`api_router_with`]`(state)` on `listener` until `shutdown` completes.
pub async fn serve(
    listener: tokio::net::TcpListener,
    state: AppState,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    serve_with_config(listener, state, &ApiConfig::default(), shutdown).await
}

/// [`serve`] under an explicit [`ApiConfig`].
///
/// # Errors
///
/// Fails closed if `listener` is bound to a non-loopback address without authentication unless
/// `config.allow_insecure_bind` or `TANTRA_ALLOW_INSECURE_BIND` is enabled, or if a configured
/// `--tokens-file` cannot be read or parsed.
pub async fn serve_with_config(
    listener: tokio::net::TcpListener,
    state: AppState,
    config: &ApiConfig,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    if config.limits.drain_timeout.is_zero() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "drain_timeout must be greater than zero",
        ));
    }
    let local_addr = listener.local_addr()?;
    bootstrap::check_bind_security(
        local_addr,
        config.auth.is_enabled(),
        config.allow_insecure_bind,
    )
    .map_err(|e| {
        let kind = match e {
            bootstrap::StartupError::InvalidInsecureBindEnv { .. } => {
                std::io::ErrorKind::InvalidInput
            }
            _ => std::io::ErrorKind::PermissionDenied,
        };
        std::io::Error::new(kind, e)
    })?;
    let drain_state = state.clone();
    let store = match config.auth.tokens_file.as_ref() {
        Some(f) => Some(
            FileTokenStore::new(f.clone())
                .map_err(|e| StartupError::TokenFileLoad {
                    path: f.clone(),
                    reason: e.to_string(),
                })
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?,
        ),
        None => None,
    };
    let (router, auth_layer) = build_router_with_store_and_auth(state, config, store);
    let result = async {
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let serve = std::future::IntoFuture::into_future(
            axum::serve(listener, router).with_graceful_shutdown(async move {
                let _ = stop_rx.await;
            }),
        );
        tokio::pin!(serve);
        let mut shutdown = Box::pin(shutdown);
        tokio::select! {
            served = &mut serve => return served,
            () = &mut shutdown => {}
        }
        drain_state.begin_drain();
        tracing::info!(
            grace_ms = u64::try_from(config.limits.drain_grace.as_millis()).unwrap_or(u64::MAX),
            timeout_ms = u64::try_from(config.limits.drain_timeout.as_millis()).unwrap_or(u64::MAX),
            "draining: readiness now 503"
        );
        // Keep accepting while the load balancer notices `/readyz` flipping.
        tokio::select! {
            served = &mut serve => return served,
            () = tokio::time::sleep(config.limits.drain_grace) => {}
        }
        let _ = stop_tx.send(());
        match tokio::time::timeout(config.limits.drain_timeout, &mut serve).await {
            Ok(served) => {
                tracing::info!("drain finished");
                served
            }
            Err(_) => {
                tracing::error!("drain timed out; connections were still open");
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "drain did not finish within {}ms",
                        config.limits.drain_timeout.as_millis()
                    ),
                ))
            }
        }
    }
    .await;

    if let Some(auth) = auth_layer {
        auth.flush_audit().await;
    }
    result
}

/// `(METHOD, openapi_path)` for every `/api/v2` route in registration order,
/// derived directly from the single route registry (`{param}` spelling).
pub fn api_endpoints() -> Vec<(String, String)> {
    let (v2, _root) = registry_parts();
    v2.into_iter()
        .map(|e| (e.method.to_owned(), openapi::brace_path(e.path)))
        .collect()
}

/// The capability manifest: endpoints come from the registry, never a hand-kept list.
pub(crate) fn capability_manifest() -> tantra_runtime_api::CapabilityManifest {
    let (v2, _root) = registry_parts();
    tantra_runtime_api::CapabilityManifest {
        crates: vec![
            "tantra-runtime-api".to_string(),
            env!("CARGO_PKG_NAME").to_string(),
        ],
        market_packs: vec!["india".to_string(), "null".to_string()],
        endpoints: v2
            .iter()
            .map(|e| format!("{} {}", e.method, openapi::brace_path(e.path)))
            .collect(),
        not_implemented: Vec::new(),
        toolsets: vec!["strategies".to_string(), "indicators".to_string()],
        adapters: vec![],
        features: std::collections::BTreeMap::new(),
    }
}

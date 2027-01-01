//! Canonical REST route table and handler wrappers, mounted under `/api/v2`.

use std::sync::Arc;

use axum::Router;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{Json, Response};
use tantra_runtime_api::{
    ApiResponse, Capabilities, CapabilitiesResponse, CompiledStrategy, OrdersBasketRequest,
    OrdersRequest, ResponseEnvelope, SessionStatusDto, StrategiesResponse, SweepRequest,
    VerifyStrategyRequest, VerifyStrategyResponse,
};

use crate::caller::Caller;
use crate::chat::{acp_ws_handler, chat_ws_handler};
use crate::market::{self, ApiQuery};
use crate::reports::{
    get_concentration_risk, get_equity_curve, get_fees_report, get_ledger, get_order_fills,
    get_portfolio_snapshots, get_position_audit, get_tax_report, get_weighted_average_cost,
};
use crate::route_table::{RouteEntry, RouteTable};
use crate::trade_journal::{
    get_trade_journal_accounts, get_trade_journal_calendar, get_trade_journal_compare,
    get_trade_journal_notes, get_trade_journal_overview, get_trade_journal_trades,
    patch_trade_journal_trade, post_trade_journal_account, post_trade_journal_note,
};
use crate::{
    ApiJson, AppState, RouteScope, capability_manifest, dossiers, ingest, openapi, orders,
    portfolio, profile, runs, strategy_loop, streams::get_backtest_events, trading_state,
};

/// Get capabilities.
pub async fn get_capabilities(
    State(_state): State<Arc<AppState>>,
) -> Json<ResponseEnvelope<CapabilitiesResponse>> {
    Json(ApiResponse::success(Capabilities {
        capabilities: capability_manifest(),
    }))
}

/// Get current broker session lease and outbound egress status.
pub async fn get_session_status(
    State(state): State<Arc<AppState>>,
) -> Json<ResponseEnvelope<SessionStatusDto>> {
    Json(ApiResponse::success(state.current_session_status().await))
}

/// Get health status.
pub async fn get_health(
    State(state): State<Arc<AppState>>,
) -> Json<ResponseEnvelope<tantra_runtime_api::research_flow::HealthResponse>> {
    let library = match state.library() {
        None => "disabled",
        Some(c) if c.is_healthy() => "healthy",
        Some(_) => "unhealthy",
    };
    Json(ApiResponse::success(
        tantra_runtime_api::research_flow::HealthResponse {
            status: "ok".to_owned(),
            library: library.to_owned(),
            risk: state.risk_engine.status(),
            risk_persistence: if state.risk_persistence_enabled() {
                "enabled"
            } else {
                "disabled"
            }
            .to_owned(),
        },
    ))
}

/// Lists the strategies compiled in this process, ordered by id.
pub async fn get_strategies(
    State(state): State<Arc<AppState>>,
    caller: Caller,
) -> Json<ResponseEnvelope<StrategiesResponse>> {
    let mut resp = state
        .strategies
        .with(&caller.0, |c| tantra_runtime_api::list_strategies(c));
    resp.builtin =
        tantra_runtime_engine::runtime::registry::StrategyRegistry::builtin().builtin_dtos();
    Json(ApiResponse::success(resp))
}

/// Compiles a manifest (the same step as verify) and keeps it in the session catalog.
pub async fn post_strategies(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    ApiJson(body): ApiJson<serde_json::Value>,
) -> (StatusCode, Json<ResponseEnvelope<CompiledStrategy>>) {
    let compiled = tantra_runtime_api::parse_compile_request(body).and_then(|req| {
        state.strategies.with(&caller.0, |catalog| {
            tantra_runtime_api::compile_strategy(catalog, req.manifest)
        })
    });
    match compiled {
        Ok(strategy) => (StatusCode::OK, Json(ApiResponse::success(strategy))),
        Err(detail) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(ApiResponse::error(detail)),
        ),
    }
}

/// Verifies a manifest and returns its IR.
pub async fn post_verify_strategy(
    ApiJson(manifest): ApiJson<VerifyStrategyRequest>,
) -> (StatusCode, Json<ResponseEnvelope<VerifyStrategyResponse>>) {
    match tantra_runtime_api::verify_strategy(manifest) {
        Ok(ir) => (StatusCode::OK, Json(ApiResponse::success(ir))),
        Err(detail) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(ApiResponse::error(detail)),
        ),
    }
}

/// Post sweeps.
pub async fn post_sweeps(
    State(state): State<Arc<AppState>>,
    access: crate::caller::RunAccess,
    ApiJson(request): ApiJson<SweepRequest>,
) -> Response {
    runs::post_sweeps(State(state), access, ApiJson(request)).await
}

/// Get sweep by id.
pub async fn get_sweep_by_id(
    State(state): State<Arc<AppState>>,
    access: crate::caller::RunAccess,
    Path(id): Path<String>,
) -> Response {
    runs::get_sweep_by_id(State(state), access, Path(id)).await
}

/// Get orders.
pub async fn get_orders(
    State(state): State<Arc<AppState>>,
    caller: crate::caller::Caller,
    query: ApiQuery<tantra_runtime_api::OrdersQuery>,
) -> Response {
    orders::get_orders(State(state), caller, query).await
}

/// Post orders.
///
/// Ledger key, in order: the `Idempotency-Key` header, the body's `client_order_id`, else a
/// fresh UUID (`.agents/rules/security-and-secrets.md` §2.3: never a constant key, which would
/// make every keyless order a duplicate of the first). Differing header and body keys are a 422.
pub async fn post_orders(
    State(state): State<Arc<AppState>>,
    caller: crate::caller::Caller,
    headers: axum::http::HeaderMap,
    ApiJson(mut body): ApiJson<OrdersRequest>,
) -> Response {
    let bad_key = |why: &str| {
        market::failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            tantra_runtime_api::ErrorDetail::new(
                tantra_runtime_api::ErrorCode::ValidationInvalidRequest,
                why.to_string(),
            )
            .with_context(serde_json::json!({"field": "Idempotency-Key"})),
        )
    };
    if let Some(raw) = headers.get("idempotency-key") {
        let key = match raw.to_str().map(str::trim) {
            Ok(k) if (1..=128).contains(&k.chars().count()) => k.to_string(),
            _ => return bad_key("Idempotency-Key must be 1-128 visible characters"),
        };
        match body.client_order_id.as_deref() {
            Some(existing) if existing != key => {
                return bad_key("Idempotency-Key header differs from client_order_id in the body");
            }
            _ => body.client_order_id = Some(key),
        }
    }
    let order_id = uuid::Uuid::new_v4().to_string();
    orders::post_orders(State(state), ApiJson(body), order_id, &caller.0).await
}

/// Close positions.
pub async fn post_close_positions(
    State(state): State<Arc<AppState>>,
    caller: crate::caller::Caller,
) -> Response {
    orders::post_close_positions(State(state), caller).await
}

/// The canonical route table as an axum router expecting `State<Arc<AppState>>`.
pub fn router() -> Router<Arc<AppState>> {
    table().finish().0
}

/// Every route [`router`] serves, with its scope and body cap (`:param` spelling).
pub fn manifest() -> Vec<RouteEntry> {
    table().finish().1
}

const PUBLIC: RouteScope = RouteScope::Public;
const AUTHED: RouteScope = RouteScope::Authenticated;
const READ: RouteScope = RouteScope::Required("read");
const TRADE: RouteScope = RouteScope::Required("trade");
const ADMIN: RouteScope = RouteScope::Required("admin");
const RESEARCH: RouteScope = RouteScope::Required("research");

/// Body cap of the `POST /bars` ingest route.
const BARS_BODY_BYTES: usize = 16 * 1024 * 1024;
/// Body cap of strategy, backtest, sweep and study POST routes.
const STUDY_BODY_BYTES: usize = 4 * 1024 * 1024;

/// Body cap of `POST /research/dossiers`.
const DOSSIER_BODY_BYTES: usize = 2 * 1024 * 1024;
/// Body cap of `POST /research/dossiers/:id/verify` (the body is ignored).
const DOSSIER_VERIFY_BODY_BYTES: usize = 1024;

/// Body cap of `POST /orders/basket` (up to `MAX_BASKET_ORDERS` placements).
const BASKET_BODY_BYTES: usize = 256 * 1024;

/// Stage a basket of placements in the approval queue.
pub async fn post_orders_basket(
    State(state): State<Arc<AppState>>,
    caller: crate::caller::Caller,
    ApiJson(body): ApiJson<OrdersBasketRequest>,
) -> Response {
    orders::post_orders_basket(State(state), body, &caller.0).await
}

fn table() -> RouteTable {
    RouteTable::new()
        .get("/capabilities", get_capabilities, PUBLIC)
        .with_enveloped_response::<tantra_runtime_api::CapabilitiesResponse>(
            "Compiled-in capabilities",
        )
        .get("/health", get_health, PUBLIC)
        .with_enveloped_response::<tantra_runtime_api::research_flow::HealthResponse>(
            "Server health and risk gate status",
        )
        .get("/session", get_session_status, PUBLIC)
        .with_op_id("getSessionStatus")
        .with_summary("Current broker session lease and outbound egress status")
        .with_tag("meta")
        .with_response_schema::<ResponseEnvelope<SessionStatusDto>>(
            "Current broker session lease and outbound egress status",
        )
        .get("/openapi.json", openapi::get_openapi, PUBLIC)
        .with_response_schema::<tantra_runtime_api::profile::FreeFormJson>(
            "This OpenAPI 3.1 document",
        )
        .get("/instruments", market::get_instruments, READ)
        .with_enveloped_response::<tantra_runtime_api::InstrumentsResponse>(
            "Instruments passing the query filters",
        )
        .get("/instruments/:id", market::get_instrument_by_id, READ)
        .with_enveloped_response::<tantra_runtime_api::InstrumentDto>("One reference instrument")
        .get("/quotes", market::get_quotes, READ)
        .with_enveloped_response::<tantra_runtime_api::QuotesResponse>(
            "Latest top-of-book per requested symbol",
        )
        .get("/bars/:id", market::get_bars, READ)
        .with_enveloped_response::<tantra_runtime_api::BarsResponse>(
            "Bars in ascending ts_event order",
        )
        .post_capped(
            "/bars/download",
            market::post_bars_download,
            RESEARCH,
            4_096,
        )
        .with_request_schema::<market::BarsDownloadRequest>()
        .with_enveloped_response::<market::BarsDownloadResponse>("Bars downloaded and ingested")
        .get("/depth/:id", market::get_depth, READ)
        .with_enveloped_response::<tantra_runtime_api::DepthResponse>("Order book depth per side")
        // Market reference data (Phase 3): symbol profile + calendar, backed
        // by tantra-data's symbol-profile / calendar ingestion.
        .post_capped("/bars", ingest::post_bars, TRADE, BARS_BODY_BYTES)
        .with_request_schema::<tantra_runtime_api::BarsIngestRequest>()
        .with_enveloped_response::<tantra_runtime_api::BarsIngestResponse>(
            "Number of bars queued for the bar pump",
        )
        .get("/trading-state", trading_state::get_trading_state, ADMIN)
        .with_response_schema::<ResponseEnvelope<tantra_runtime_api::TradingStateResponse>>(
            "Current operator trading state",
        )
        .put("/trading-state", trading_state::put_trading_state, ADMIN)
        .with_request_schema::<tantra_runtime_api::TradingStateRequest>()
        .with_response_schema::<ResponseEnvelope<tantra_runtime_api::TradingStateChange>>(
            "Updated operator trading state",
        )
        .get("/profile", profile::get_profile, AUTHED)
        .with_enveloped_response::<tantra_runtime_api::Profile>("The caller's profile")
        .put("/profile", profile::put_profile, AUTHED)
        .with_request_schema::<tantra_runtime_api::Profile>()
        .with_enveloped_response::<tantra_runtime_api::Profile>(
            "The stored profile after the write",
        )
        .get("/profile/layouts", profile::get_layouts, AUTHED)
        .with_enveloped_response::<tantra_runtime_api::LayoutsResponse>("Named layouts")
        .put("/profile/layouts/:name", profile::put_layout, AUTHED)
        .with_request_schema::<tantra_runtime_api::LayoutDocument>()
        .with_enveloped_response::<tantra_runtime_api::ProfileRevision>(
            "Profile revision after the write",
        )
        .delete("/profile/layouts/:name", profile::delete_layout, AUTHED)
        .with_enveloped_response::<tantra_runtime_api::ProfileRevision>(
            "Profile revision after the delete",
        )
        .get("/profile/modules", profile::get_modules, AUTHED)
        .with_enveloped_response::<tantra_runtime_api::ModulesResponse>("Modules by id")
        .put("/profile/modules/:id", profile::put_module, AUTHED)
        .with_request_schema::<tantra_runtime_api::Module>()
        .with_enveloped_response::<tantra_runtime_api::ProfileRevision>(
            "Profile revision after the write",
        )
        .delete("/profile/modules/:id", profile::delete_module, AUTHED)
        .with_enveloped_response::<tantra_runtime_api::ProfileRevision>(
            "Profile revision after the delete",
        )
        .get("/portfolio", portfolio::get_portfolio, READ)
        .with_enveloped_response::<tantra_runtime_api::PortfolioSummaryResponse>(
            "Valued portfolio summary",
        )
        .get("/portfolio/accounts", portfolio::get_accounts, READ)
        .with_enveloped_response::<tantra_runtime_api::PortfolioAccountsResponse>("Valued accounts")
        .get("/portfolio/positions", portfolio::get_positions, READ)
        .with_enveloped_response::<tantra_runtime_api::PortfolioPositionsResponse>(
            "Valued open positions",
        )
        .get("/portfolio/holdings", portfolio::get_holdings, READ)
        .with_enveloped_response::<tantra_runtime_api::PortfolioHoldingsResponse>("Valued holdings")
        .get("/portfolio/trades", portfolio::get_trades, READ)
        .with_enveloped_response::<tantra_runtime_api::TradesResponse>("Trade history")
        .get("/portfolios", portfolio::list_portfolios, READ)
        .with_enveloped_response::<tantra_runtime_api::PortfoliosListResponse>("Stored portfolios")
        .get("/portfolios/:id", portfolio::get_portfolio_by_id, READ)
        .with_enveloped_response::<tantra_runtime_api::PortfolioSummaryResponse>(
            "One valued portfolio",
        )
        .get("/portfolios/:id/risk", portfolio::get_portfolio_risk, READ)
        .with_enveloped_response::<tantra_runtime_api::PortfolioRiskResponse>("Portfolio risk")
        .get(
            "/portfolios/:id/capital-gains",
            portfolio::get_portfolio_capital_gains,
            READ,
        )
        .post(
            "/portfolios/:id/impact",
            portfolio::post_portfolio_impact,
            READ,
        )
        .with_request_schema::<tantra_runtime_api::PortfolioImpactRequest>()
        .with_enveloped_response::<tantra_runtime_api::PortfolioImpactResponse>(
            "What-if impact and gate verdict",
        )
        .get(
            "/portfolios/:id/document",
            portfolio::get_portfolio_document,
            READ,
        )
        .with_enveloped_response::<tantra_runtime_api::portfolio_flow::PortfolioDocumentDto>(
            "The stored portfolio document",
        )
        .put_capped(
            "/portfolios/:id",
            portfolio::put_portfolio,
            AUTHED,
            tantra_runtime_engine::portfolio::portfolio_store::MAX_PORTFOLIO_BYTES,
        )
        .with_request_schema::<tantra_runtime_api::portfolio_flow::PortfolioDocumentDto>()
        .with_enveloped_response::<tantra_runtime_api::portfolio_flow::PortfolioDocumentDto>(
            "The stored portfolio document after the write",
        )
        .delete("/portfolios/:id", portfolio::delete_portfolio, AUTHED)
        .with_enveloped_response::<tantra_runtime_api::PortfolioDeletedResponse>(
            "Deleted portfolio id",
        )
        .get("/research/dossiers", dossiers::list_dossiers, READ)
        .with_enveloped_response::<tantra_runtime_api::ResearchDossiersListResponse>(
            "The caller's dossiers, newest first",
        )
        .get("/research/dossiers/:id", dossiers::get_dossier, READ)
        .with_enveloped_response::<tantra_runtime_api::ResearchDossierResponse>(
            "One stored dossier with its server check",
        )
        .post_capped(
            "/research/dossiers",
            dossiers::post_dossier,
            AUTHED,
            DOSSIER_BODY_BYTES,
        )
        .with_request_schema::<tantra_research::ResearchDossier>()
        .with_enveloped_response::<tantra_runtime_api::ResearchDossierResponse>(
            "The stored dossier with its server check",
        )
        .post_capped(
            "/research/dossiers/:id/verify",
            dossiers::verify_dossier,
            AUTHED,
            DOSSIER_VERIFY_BODY_BYTES,
        )
        .without_request_body()
        .with_enveloped_response::<tantra_runtime_api::ResearchDossierResponse>(
            "The dossier after the receipt re-check",
        )
        .get("/reports/ledger", get_ledger, READ)
        .with_enveloped_response::<tantra_runtime_api::LedgerHistoryResponse>("Ledger history page")
        .get("/reports/tax", get_tax_report, READ)
        .with_enveloped_response::<tantra_runtime_api::TaxReportResponse>("Tax report")
        .get("/reports/snapshots", get_portfolio_snapshots, READ)
        .with_enveloped_response::<tantra_runtime_api::PortfolioSnapshotsResponse>(
            "Portfolio snapshots",
        )
        .get("/reports/audit", get_position_audit, READ)
        .with_enveloped_response::<tantra_runtime_api::PositionAuditTrailResponse>(
            "Position audit trail page",
        )
        .get("/reports/concentration", get_concentration_risk, READ)
        .with_enveloped_response::<tantra_runtime_api::ConcentrationRiskResponse>(
            "Concentration risk",
        )
        .get("/reports/wac", get_weighted_average_cost, READ)
        .with_enveloped_response::<tantra_runtime_api::WeightedAverageCostResponse>(
            "Weighted average cost",
        )
        .get("/reports/fees", get_fees_report, READ)
        .with_enveloped_response::<tantra_runtime_api::FeesReportResponse>("Fees report")
        .get("/reports/equity-curve", get_equity_curve, READ)
        .with_enveloped_response::<tantra_runtime_api::PortfolioValueChartResponse>("Equity curve")
        .post_capped("/strategies", post_strategies, RESEARCH, STUDY_BODY_BYTES)
        .with_request_schema::<tantra_runtime_api::StrategiesRequest>()
        .with_enveloped_response::<tantra_runtime_api::CompiledStrategy>(
            "The compiled strategy kept in the session catalog",
        )
        .get("/strategies", get_strategies, RESEARCH)
        .with_enveloped_response::<tantra_runtime_api::StrategiesResponse>(
            "Strategies compiled in this process and the builtin registry",
        )
        .post_capped(
            "/strategies/verify",
            post_verify_strategy,
            RESEARCH,
            STUDY_BODY_BYTES,
        )
        .with_request_schema::<tantra_runtime_api::VerifyStrategyRequest>()
        .with_enveloped_response::<tantra_runtime_api::VerifyStrategyResponse>(
            "The verified strategy IR",
        )
        .post_capped(
            "/backtests",
            runs::post_backtests,
            RESEARCH,
            STUDY_BODY_BYTES,
        )
        .with_request_schema::<tantra_runtime_api::BacktestRequest>()
        .with_enveloped_response::<tantra_runtime_api::BacktestResponse>(
            "The submitted backtest run",
        )
        .get("/backtests", runs::get_backtests, RESEARCH)
        .with_enveloped_response::<Vec<tantra_runtime_api::RunManifest>>(
            "The caller's backtest run manifests",
        )
        .get("/backtests/:id", runs::get_backtest_by_id, RESEARCH)
        .with_enveloped_response::<tantra_runtime_api::BacktestResponse>("One backtest run")
        .get(
            "/backtests/:id/journal",
            runs::get_backtest_journal,
            RESEARCH,
        )
        .with_enveloped_response::<tantra_runtime_api::TradesResponse>(
            "Trades reconstructed from the run journal",
        )
        .get("/backtests/:id/events", get_backtest_events, RESEARCH)
        .raw_transport("sse")
        .post_capped("/sweeps", post_sweeps, RESEARCH, STUDY_BODY_BYTES)
        .with_request_schema::<tantra_runtime_api::SweepRequest>()
        .with_enveloped_response::<tantra_runtime_api::SweepResponse>("The submitted sweep job")
        .get("/sweeps", runs::get_sweeps, RESEARCH)
        .with_enveloped_response::<Vec<tantra_runtime_api::RunManifest>>(
            "The caller's sweep run manifests",
        )
        .get("/sweeps/:id", get_sweep_by_id, RESEARCH)
        .with_enveloped_response::<tantra_runtime_api::SweepResponse>("One sweep job")
        .get("/sweeps/:id/journal", runs::get_sweep_journal, RESEARCH)
        .with_enveloped_response::<()>(
            "Never succeeds: a sweep has one journal per trial, so the route answers 422",
        )
        .post("/orders", post_orders, TRADE)
        .with_request_schema::<tantra_runtime_api::OrdersRequest>()
        .with_enveloped_response::<tantra_runtime_api::order_flow::PlaceOrderResponse>(
            "The recorded order, or the approval-queue acknowledgement",
        )
        .post_capped(
            "/orders/basket",
            post_orders_basket,
            TRADE,
            BASKET_BODY_BYTES,
        )
        .with_request_schema::<tantra_runtime_api::OrdersBasketRequest>()
        .with_enveloped_response::<tantra_runtime_api::order_flow::BasketQueuedResponse>(
            "Basket staged in the approval queue",
        )
        .get("/orders", get_orders, TRADE)
        .with_enveloped_response::<tantra_runtime_api::responses::OrdersResponse>(
            "The caller's ledger orders, oldest first",
        )
        .get("/orders/:id/fills", get_order_fills, READ)
        .with_enveloped_response::<tantra_runtime_api::OrderFillsResponse>(
            "Fills belonging to the order",
        )
        .post("/positions/close", post_close_positions, TRADE)
        .without_request_body()
        .with_enveloped_response::<tantra_runtime_api::order_flow::PositionsCloseResponse>(
            "Closing orders were generated",
        )
        .post_capped(
            "/studies/strategy-loop/evaluate",
            strategy_loop::post_evaluate,
            READ,
            STUDY_BODY_BYTES,
        )
        .post_capped(
            "/studies/strategy-loop/sweep",
            strategy_loop::post_sweep,
            READ,
            STUDY_BODY_BYTES,
        )
        .post_capped(
            "/studies/strategy-loop/recommend-hedge",
            strategy_loop::post_recommend_hedge,
            READ,
            STUDY_BODY_BYTES,
        )
        // Trade-performance journal (distinct from run/backtest journals and
        // the operator journal): backed by tantra-ledger-performance.
        .get("/trade-journal/accounts", get_trade_journal_accounts, READ)
        .with_enveloped_response::<tantra_runtime_api::trade_journal::JournalAccountsResponse>(
            "Journal accounts",
        )
        .post("/trade-journal/accounts", post_trade_journal_account, TRADE)
        .with_request_schema::<tantra_runtime_api::trade_journal::CreateAccountRequest>()
        .with_enveloped_response_status::<tantra_runtime_api::trade_journal::JournalAccountCreatedDto>(
            "201",
            "The created journal account",
        )
        .get("/trade-journal/overview", get_trade_journal_overview, READ)
        .with_enveloped_response::<tantra_runtime_api::trade_journal::OverviewResponse>(
            "Performance metrics and edge score",
        )
        .get("/trade-journal/trades", get_trade_journal_trades, READ)
        .with_enveloped_response::<tantra_runtime_api::trade_journal::TradesListResponse>(
            "Closed trades, cursor-paginated",
        )
        .patch(
            "/trade-journal/trades/:id",
            patch_trade_journal_trade,
            TRADE,
        )
        .with_request_schema::<tantra_runtime_api::trade_journal::PatchTradeRequest>()
        .with_enveloped_response::<tantra_runtime_api::trade_journal::TradeAnnotationDto>(
            "The updated trade annotation",
        )
        .get("/trade-journal/calendar", get_trade_journal_calendar, READ)
        .with_enveloped_response::<tantra_runtime_api::trade_journal::CalendarResponse>(
            "Daily P&L calendar for a month",
        )
        .get("/trade-journal/notes", get_trade_journal_notes, READ)
        .with_enveloped_response::<tantra_runtime_api::trade_journal::NotesListResponse>(
            "Day-keyed journal notes",
        )
        .post("/trade-journal/notes", post_trade_journal_note, TRADE)
        .with_request_schema::<tantra_runtime_api::trade_journal::CreateNoteRequest>()
        .with_enveloped_response_status::<tantra_runtime_api::trade_journal::JournalNoteSavedResponse>(
            "201",
            "Note saved",
        )
        .get("/trade-journal/compare", get_trade_journal_compare, READ)
        .with_enveloped_response::<tantra_runtime_api::trade_journal::CompareResponse>(
            "Two-account or prior-period comparison",
        )
        // Paper-exchange live socket: accepts place/cancel order commands.
        // Chat WebSocket: hits a real LLM, so it requires any valid token.
        .get("/ws/chat", chat_ws_handler, AUTHED)
        .raw_transport("websocket")
        // ACP agent WebSocket (agent plan 0019 Phase 2): real LLM + tools, any valid token.
        .get("/acp", acp_ws_handler, AUTHED)
        .raw_transport("websocket")
        // MCP Streamable-HTTP (JSON replies): caller-scoped sessions, plan 0014 B3.
        .post_capped(
            "/mcp",
            crate::mcp_route::post_mcp,
            AUTHED,
            crate::mcp_route::MCP_BODY_BYTES,
        )
        .raw_transport("json-rpc")
        .delete("/mcp", crate::mcp_route::delete_mcp, AUTHED)
        .raw_transport("json-rpc")
}

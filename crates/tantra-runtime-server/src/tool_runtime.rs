//! LLM-independent tool composition shared by the chat agent, ACP host and `/api/v2/mcp`.

use std::sync::{Arc, OnceLock, Weak};

/// Resolved start-up settings the tool runtime needs beyond the shared ports
/// (`TANTRA_REGIME_INSTRUMENT`, `TANTRA_JOBS_PATH`, `TANTRA_DECISION_AUDIT_DB`),
/// supplied by `serve_config::resolve`.
#[derive(Clone, Default)]
pub struct ToolRuntimeSettings {
    /// Instrument the snapshot tool derives its regime from.
    pub regime_instrument: Option<String>,
    /// File job registry path (used when no database is configured).
    pub jobs_path: Option<std::path::PathBuf>,
    /// Optional decision-audit reader backing MCP `explain_decision` (`tantra-agent` gap 0021).
    pub decision_audit_reader: Option<Arc<dyn tantra_agent_replay::DecisionAuditReader>>,
    /// Optional intraday option-chain reader backing `options_oi_timeseries` (gap 0046).
    pub intraday_chain_reader: Option<Arc<dyn tantra_market_store::IntradayChainTimeseriesReader>>,
    /// Optional continuous futures OI reader backing `futures_buildup_cycle` (gap 0046).
    pub futures_oi_reader: Option<Arc<dyn tantra_market_store::FuturesContinuousOiReader>>,
}

impl std::fmt::Debug for ToolRuntimeSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolRuntimeSettings")
            .field("regime_instrument", &self.regime_instrument)
            .field("jobs_path", &self.jobs_path)
            .field(
                "decision_audit_reader",
                &self.decision_audit_reader.as_ref().map(|_| "<configured>"),
            )
            .field(
                "intraday_chain_reader",
                &self.intraday_chain_reader.as_ref().map(|_| "<configured>"),
            )
            .field(
                "futures_oi_reader",
                &self.futures_oi_reader.as_ref().map(|_| "<configured>"),
            )
            .finish()
    }
}

use tantra_agent_chat::ToolRegistry;
use tantra_agent_chat_tools::ports::alert::{AlertReader, AlertWriter};
use tantra_agent_chat_tools::ports::market::MarketReader;
use tantra_agent_chat_tools::ports::portfolio::PortfolioReader;
use tantra_risk::SharedRiskEngine;
use tantra_runtime_api::SharedLedger;
use tantra_runtime_engine::chat::chat_adapters::LedgerPortfolioReader;

use crate::AppState;
use crate::chat::jobs_registry;
use crate::mcp_route::McpSessions;
use tantra_runtime_engine::chat::chat_market::{FeedMarketReader, FeedSnapshotSource};
use tantra_runtime_engine::exec::chat_portfolio::{CallerPortfolioReader, SessionCallers};
use tantra_runtime_engine::runtime::market_feed::ports::{
    BarReader, DepthReader, InstrumentMaster, QuoteReader,
};

/// The tool catalog, MCP server and caller/session registries, built without any LLM
/// (docs/gaps/0045 item 1). Always constructed at startup and held on [`AppState::tools`] so
/// `/api/v2/mcp` works with no LLM provider configured; [`crate::chat::ChatRuntime`] reuses the
/// same instance (same MCP server, sessions, caller registry and loop cell) when an LLM exists.
pub struct ToolRuntime {
    /// Final chat tool registry (read-only tools plus the quant MCP tools mounted back).
    pub(crate) registry: ToolRegistry,
    /// MCP server over the shared tool catalog (`POST/DELETE /api/v2/mcp`, plan 0014 B3).
    pub(crate) mcp: Arc<tantra_agent_mcp::McpServer>,
    /// Caller-bound MCP sessions for the Streamable-HTTP endpoint.
    pub(crate) mcp_sessions: Arc<McpSessions>,
    /// Live `session -> caller` registry; the portfolio tools resolve the caller through it
    /// (docs/gaps/0040 item 3).
    pub(crate) session_callers: Arc<SessionCallers>,
    /// Late-bound weak handle to the served [`AppState`] (weak to avoid an
    /// `AppState -> ToolRuntime -> port -> AppState` cycle).
    loop_cell: Arc<OnceLock<Weak<AppState>>>,
}

impl ToolRuntime {
    /// Binds the served state for in-process strategy-loop and dossier tools (first bind wins).
    pub(crate) fn bind_state(&self, state: &Arc<AppState>) {
        let _ = self.loop_cell.set(Arc::downgrade(state));
    }

    /// The live session-to-caller registry used to scope the portfolio tools.
    pub fn session_callers(&self) -> Arc<SessionCallers> {
        Arc::clone(&self.session_callers)
    }

    /// A tool runtime carrying only the presentation tools plus the MCP quant tools; the
    /// injection point for tests and lightweight embedders.
    pub fn presentation_only() -> Self {
        Self::presentation_only_with_decision_audit(None)
    }

    /// Same as [`Self::presentation_only`], optionally attaching a
    /// [`tantra_agent_replay::DecisionAuditReader`] for MCP `explain_decision`.
    pub fn presentation_only_with_decision_audit(
        decision_audit_reader: Option<Arc<dyn tantra_agent_replay::DecisionAuditReader>>,
    ) -> Self {
        let mut registry = ToolRegistry::new();
        tantra_agent_chat_tools::catalog::register_presentation_tools(&mut registry);
        let loop_cell: Arc<OnceLock<Weak<AppState>>> = Arc::new(OnceLock::new());
        let session_callers = Arc::new(SessionCallers::new());
        let mcp = Self::build_mcp(
            &mut registry,
            &loop_cell,
            &session_callers,
            decision_audit_reader,
            None,
        );
        Self {
            registry,
            mcp,
            mcp_sessions: Arc::new(McpSessions::new()),
            session_callers,
            loop_cell,
        }
    }

    /// Returns the shared [`tantra_agent_mcp::McpServer`] serving `/api/v2/mcp`.
    pub fn mcp(&self) -> Arc<tantra_agent_mcp::McpServer> {
        Arc::clone(&self.mcp)
    }

    /// One MCP server over the same catalog the chat/ACP host uses (tantra-agent plan 0022;
    /// runtime plan 0014 B3): read-only chat tools are exposed to MCP, the MCP quant tools are
    /// mounted back into `registry`, and the real engines / dossier store come from this root.
    fn build_mcp(
        registry: &mut ToolRegistry,
        loop_cell: &Arc<OnceLock<Weak<AppState>>>,
        session_callers: &Arc<SessionCallers>,
        decision_audit_reader: Option<Arc<dyn tantra_agent_replay::DecisionAuditReader>>,
        bars: Option<Arc<dyn BarReader>>,
    ) -> Arc<tantra_agent_mcp::McpServer> {
        let mut server = tantra_agent_mcp::McpServer::new()
            .with_allocation_engine(Arc::new(
                tantra_runtime_engine::runtime::quant_adapters::LedgerAllocationEngine,
            ))
            .with_option_pricing(Arc::new(
                tantra_runtime_engine::runtime::quant_adapters::BlackScholesPricing,
            ))
            .with_dossier_sink(Arc::new(crate::dossier_sink::RuntimeDossierSink::new(
                Arc::clone(loop_cell),
                Arc::clone(session_callers),
            )))
            .with_research_progress_sink(Arc::new(
                crate::dossier_sink::RuntimeResearchProgressSink::new(
                    Arc::clone(loop_cell),
                    Arc::clone(session_callers),
                ),
            ))
            .with_library_port(Arc::new(crate::mcp_ports::RuntimeLibraryPort::new(
                Arc::clone(loop_cell),
            )))
            .with_run_job_port(Arc::new(crate::mcp_ports::RuntimeRunJobPort::new(
                Arc::clone(loop_cell),
            )))
            .with_loop_port(Arc::new(
                crate::strategy_loop::RuntimeStrategyLoopPort::new(Arc::clone(loop_cell)),
            ))
            .with_trade_plan_port(Arc::new(crate::trade_plan::RuntimeTradePlanPort::new(
                bars.clone(),
                Arc::clone(loop_cell),
            )))
            .with_pattern_port(Arc::new(crate::trade_plan::RuntimePatternPort::new(
                bars,
                Arc::clone(loop_cell),
            )))
            .with_screener_port(Arc::new(crate::alerts_ports::RuntimeScreenerPort::new(
                Arc::clone(loop_cell),
            )))
            .with_universe_port(Arc::new(crate::alerts_ports::RuntimeUniversePort::new(
                Arc::clone(loop_cell),
            )))
            .with_alert_rule_port(Arc::new(crate::alerts_ports::RuntimeAlertRulePort::new(
                Arc::clone(loop_cell),
            )))
            .with_watchlist_port(Arc::new(crate::alerts_ports::RuntimeWatchlistPort::new(
                Arc::clone(loop_cell),
            )))
            .with_chat_tools(registry.snapshot());
        if let Some(reader) = decision_audit_reader {
            server = server.with_decision_audit_reader(reader);
        }
        let mcp = Arc::new(server);
        tantra_agent_mcp::register_quant_chat_tools(registry, Arc::clone(&mcp));
        mcp
    }

    /// Builds the full tool runtime from the same ports `AppState` serves routes from. See
    /// the former `ChatRuntime::from_config` per-port wiring: market,
    /// content, calendar, fundamentals, funds, IPOs, tax, strategy, alerts and trade tools all
    /// read through the data-root projections and shared ledger.
    #[allow(clippy::too_many_arguments)]
    pub fn from_parts(
        instruments: Arc<dyn InstrumentMaster>,
        bars: Arc<dyn BarReader>,
        quotes: Arc<dyn QuoteReader>,
        depth: Arc<dyn DepthReader>,
        risk_engine: SharedRiskEngine,
        profiles: Arc<tantra_runtime_engine::portfolio::profile_store::ProfileStore>,
        shared_ledger: Arc<SharedLedger>,
        data_root: &std::path::Path,
        portfolios: Option<Arc<dyn crate::PortfolioRepository>>,
    ) -> anyhow::Result<Self> {
        Self::from_parts_with_db(
            instruments,
            bars,
            quotes,
            depth,
            risk_engine,
            profiles,
            shared_ledger,
            data_root,
            portfolios,
            None,
        )
    }

    /// Same as [`Self::from_parts`], wiring [`tantra_runtime_engine::jobs::SqlxJobRegistry`]
    /// when `database` is provided (gap 0032).
    #[allow(clippy::too_many_arguments)]
    pub fn from_parts_with_db(
        instruments: Arc<dyn InstrumentMaster>,
        bars: Arc<dyn BarReader>,
        quotes: Arc<dyn QuoteReader>,
        depth: Arc<dyn DepthReader>,
        risk_engine: SharedRiskEngine,
        profiles: Arc<tantra_runtime_engine::portfolio::profile_store::ProfileStore>,
        shared_ledger: Arc<SharedLedger>,
        data_root: &std::path::Path,
        portfolios: Option<Arc<dyn crate::PortfolioRepository>>,
        database: Option<&tantra_runtime_persistence::Database>,
    ) -> anyhow::Result<Self> {
        Self::from_parts_with_clock(
            instruments,
            bars,
            quotes,
            depth,
            risk_engine,
            profiles,
            shared_ledger,
            data_root,
            portfolios,
            database,
            Arc::new(tantra_runtime_engine::runtime::clock::SystemWallClock),
            ToolRuntimeSettings::default(),
        )
    }

    /// Same as [`Self::from_parts_with_db`], with the wall clock the market, snapshot and
    /// study readers read (gap 0025).
    #[allow(clippy::too_many_arguments)]
    pub fn from_parts_with_clock(
        instruments: Arc<dyn InstrumentMaster>,
        bars: Arc<dyn BarReader>,
        quotes: Arc<dyn QuoteReader>,
        depth: Arc<dyn DepthReader>,
        risk_engine: SharedRiskEngine,
        profiles: Arc<tantra_runtime_engine::portfolio::profile_store::ProfileStore>,
        shared_ledger: Arc<SharedLedger>,
        data_root: &std::path::Path,
        portfolios: Option<Arc<dyn crate::PortfolioRepository>>,
        database: Option<&tantra_runtime_persistence::Database>,
        clock: Arc<dyn tantra_runtime_engine::runtime::clock::WallClock>,
        settings: ToolRuntimeSettings,
    ) -> anyhow::Result<Self> {
        let mut registry = ToolRegistry::new();
        let session_callers = Arc::new(SessionCallers::new());
        let loop_cell: Arc<OnceLock<Weak<AppState>>> = Arc::new(OnceLock::new());
        // Portfolio-backed tools: `shared_ledger` implements all four ledger-repository traits, so
        // `LedgerPortfolioReader` answers real accounts/positions/tax lots/orders/cash/P&L, but
        // across every caller. `CallerPortfolioReader` narrows it per chat session to the bound
        // caller's own paper account plus their stored portfolios, failing closed otherwise
        // (docs/gaps/0040 item 3).
        let portfolio: Arc<dyn PortfolioReader> = Arc::new(CallerPortfolioReader::new(
            Arc::new(LedgerPortfolioReader::new(
                shared_ledger.clone(),
                shared_ledger.clone(),
                shared_ledger.clone(),
                shared_ledger.clone(),
            )),
            Arc::clone(&session_callers),
            portfolios,
        ));
        let mut feed_market = FeedMarketReader::new(
            instruments.clone(),
            bars.clone(),
            quotes.clone(),
            risk_engine.clone(),
        )
        .with_block_deals(data_root)
        .with_corporate_actions(data_root)
        .with_oi_store(data_root)
        .with_institutional_flows(data_root)
        .with_delivery(data_root)
        .with_economic_calendar(data_root)
        .with_depth_reader(depth)
        .with_clock(Arc::clone(&clock));
        if let Some(reader) = settings.intraday_chain_reader {
            feed_market = feed_market.with_intraday_chain_reader(reader);
        }
        if let Some(reader) = settings.futures_oi_reader {
            feed_market = feed_market.with_futures_oi_reader(reader);
        }
        let market: Arc<dyn MarketReader> = Arc::new(feed_market);
        // The market reader deliberately wires no live `TradeReader`: no broker trade feed
        // exists in this runtime yet (real feeds remain `tantra-market` gaps 0001/0002), so
        // `quote` honestly falls back to the bid/ask midpoint until one is attached.
        let mut snapshot = FeedSnapshotSource::new(instruments.clone())
            .with_risk_engine(risk_engine.clone())
            .with_clock(Arc::clone(&clock));
        if let Some(regime_instrument) = settings
            .regime_instrument
            .as_deref()
            .and_then(tantra_runtime_engine::chat::chat_market::parse_instrument)
        {
            snapshot = snapshot.with_regime(bars.clone(), regime_instrument);
        }
        let snapshots: Arc<dyn tantra_agent_chat_tools::ports::snapshot::SnapshotSource> =
            Arc::new(snapshot);
        // News/filings content tools (agent plan 0006 Phase 3): filings and news read
        // through the `tantra-data` projections (`{data_root}/catalog/filings` and
        // `{data_root}/catalog/news`).
        let content: Arc<dyn tantra_agent_chat_tools::ports::content::ContentReader> = Arc::new(
            tantra_runtime_engine::chat::chat_content::FeedContentReader::with_filings(data_root)
                .with_news(data_root),
        );
        // Economic-calendar tool (agent plan 0007 Track 2 Phase 5, docs/gaps/0007 item 3b):
        // the calendar is exported Python-side to `{root}/catalog/economic_calendar` and read
        // through `EconomicCalendarProjectionReader` (closes `tantra-data` gap 0018; see
        // `tantra_runtime_engine::chat::chat_calendar`).
        let calendar: Arc<dyn tantra_agent_chat_tools::ports::calendar::CalendarReader> = Arc::new(
            tantra_runtime_engine::chat::chat_calendar::FeedCalendarReader::new()
                .with_economic_calendar(data_root),
        );
        // Fundamentals / mutual-fund / IPO tools (agent plan 0007 Track 3 Phases 6-8): all
        // three readers are wired to the `tantra-data` projections landed 2026-11-14 —
        // fundamentals (`{root}/catalog/fundamentals` + `fundamental_ratios`, gap 0020, item
        // 14), mutual funds + IPO (`{root}/catalog/mutual_funds` + `mf_nav` + `mf_returns` +
        // `ipos` + `ipo_subscriptions`, gaps 0021/0022, items 15/16). Fund *holdings* remain
        // unsourced (no free verified holdings feed), so `fund_holdings` keeps its explicit
        // gap citation (see `tantra_runtime_engine::chat::chat_fund`).
        let fundamental: Arc<dyn tantra_agent_chat_tools::ports::fundamental::FundamentalReader> =
            Arc::new(
                tantra_runtime_engine::chat::chat_fundamental::FeedFundamentalReader::new()
                    .with_fundamentals(data_root),
            );
        let fund: Arc<dyn tantra_agent_chat_tools::ports::fund::FundReader> = Arc::new(
            tantra_runtime_engine::chat::chat_fund::FeedFundReader::new().with_funds(data_root),
        );
        let ipo: Arc<dyn tantra_agent_chat_tools::ports::ipo::IpoReader> = Arc::new(
            tantra_runtime_engine::chat::chat_ipo::FeedIpoReader::new().with_ipos(data_root),
        );
        // Tax / ledger-statement tools (plan 0007 Track 5 Phase 14, docs/gaps/0007 item 19):
        // `tantra-ledger-portfolio` matched lots are recorded by the fill flow and exposed
        // through the shared ledger's closed-lot history, so `tax_report`/`ledger_statement`
        // answer real realized P&L per account/date range (see `tantra_runtime_engine::chat::chat_tax`).
        let tax: Arc<dyn tantra_agent_chat_tools::ports::tax::TaxReportReader> = Arc::new(
            tantra_runtime_engine::chat::chat_tax::FeedTaxReportReader::new(shared_ledger),
        );
        let strategy_runner: Arc<dyn tantra_agent_chat_tools::ports::strategy::StrategyRunner> =
            Arc::new(crate::strategy_loop::RuntimeStrategyRunner::new(
                instruments.clone(),
                bars.clone(),
                quotes.clone(),
                Some(data_root.to_path_buf()),
            ));
        let bars_for_mcp = Arc::clone(&bars);
        let study: Arc<dyn tantra_agent_chat_tools::ports::study::StudyReader> = Arc::new(
            crate::experimental_analysis::FeedStudyReader::new(
                instruments,
                bars,
                quotes,
                data_root.to_path_buf(),
            )
            .with_clock(Arc::clone(&clock)),
        );
        tantra_agent_chat_tools::catalog::register_read_only_tools_with_studies(
            &mut registry,
            portfolio,
            market,
            content,
            calendar,
            fundamental,
            fund,
            ipo,
            tax,
            Some(snapshots),
            Some(study),
        );
        // research_calc with the real statutory fee schedule (tantra-agent gap 0022): shadows the
        // schedule-less default registered above (ToolRegistry::register replaces same-name tools).
        registry.register(Arc::new(
            tantra_agent_chat_tools::ResearchCalcTool::with_fee_schedule(
                tantra_runtime_engine::runtime::quant_adapters::india_fee_schedule(),
            ),
        ));
        // Safe trade tools (plan 0007 Track 5 Phases 12-13, docs/gaps/0007 items 17-18): the
        // trade-intent sink enqueues validated intents into the `FileJobRegistry`-backed
        // approval queue (PendingApproval human gate; `x-papertrading` marks paper intents),
        // and the strategy store answers `strategy_manage` CRUD from an in-memory store (see
        // `tantra_runtime_engine::chat::chat_trade` / `tantra_runtime_engine::chat::chat_strategy_store`).
        let trade_sink: Arc<dyn tantra_agent_chat_tools::ports::trade_intent::TradeIntentSink> =
            Arc::new(
                tantra_runtime_engine::chat::chat_trade::FeedTradeIntentSink::with_registry(
                    jobs_registry(database, settings.jobs_path.clone()),
                    Some(risk_engine.clone()),
                    crate::orders::REST_ALGO_ID,
                ),
            );
        let strategy_store: Arc<dyn tantra_agent_chat_tools::ports::strategy_store::StrategyStore> =
            Arc::new(tantra_runtime_engine::chat::chat_strategy_store::FeedStrategyStore::new());
        tantra_agent_chat_tools::catalog::register_trade_tools(
            &mut registry,
            trade_sink,
            strategy_store,
        );

        // Price alerts write the user's profile document (`ToolRisk::LocalWrite`; agent plan
        // 0006 Phase 2) — the same `Profile.alerts` value tantra-ui-web's alerts-store.ts
        // syncs via the /profile routes (docs/gaps/0004's profile-schema precedent).
        let alerts =
            Arc::new(tantra_runtime_engine::chat::chat_alerts::ProfileAlertStore::new(profiles));
        let alert_reader: Arc<dyn AlertReader> = alerts.clone();
        let alert_writer: Arc<dyn AlertWriter> = alerts.clone();
        tantra_agent_chat_tools::catalog::register_alert_tools(
            &mut registry,
            alert_reader,
            alert_writer,
        );

        // Strategy execution, bounded tuning & trade-suggestion tools (Plan 0015 Phase 3):
        // backed by real `RuntimeStrategyRunner` over market catalog, historical bars, and
        // live option chains (replacing `DefaultStrategyRunner` hardcoded stubs), plus the
        // concrete `RuntimeTradePlanPort` for `trade_suggest` (agent plan 0014).
        let trade_plan_port: Arc<dyn tantra_agent_core::trade_plan_ports::TradePlanPort> =
            Arc::new(crate::trade_plan::RuntimeTradePlanPort::new(
                Some(Arc::clone(&bars_for_mcp)),
                Arc::clone(&loop_cell),
            ));
        tantra_agent_chat_tools::catalog::register_strategy_tools_with_plan_port(
            &mut registry,
            Some(strategy_runner),
            trade_plan_port,
        );

        // Strategy-loop eval/sweep/hedge + chart-annotation tools (root plan 0015 T21.6 /
        // agent plan 0018): call the `/studies/strategy-loop/*` handlers in-process; the state
        // is bound late by `build_router_with_store` via `ToolRuntime::bind_state`.
        tantra_agent_chat_tools::catalog::register_strategy_loop_tools(
            &mut registry,
            Arc::new(crate::strategy_loop::RuntimeStrategyLoopPort::new(
                Arc::clone(&loop_cell),
            )),
        );

        // Inline `present_view` tool (agent plan 0019 Phase 2); also served on `/ws/chat`.
        tantra_agent_chat_tools::catalog::register_presentation_tools(&mut registry);

        let mcp = Self::build_mcp(
            &mut registry,
            &loop_cell,
            &session_callers,
            settings.decision_audit_reader,
            Some(bars_for_mcp),
        );
        Ok(Self {
            registry,
            mcp,
            mcp_sessions: Arc::new(McpSessions::new()),
            session_callers,
            loop_cell,
        })
    }
}

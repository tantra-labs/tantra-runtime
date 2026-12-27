//! Shared state of the REST API: the read ports the handlers depend on.
//!
//! Handlers see only the read ports owned by `tantra-ports` ([`InstrumentMaster`],
//! [`BarReader`], [`QuoteReader`], [`DepthReader`]); which adapter answers is decided here, at the composition
//! root. This crate names `tantra-feed` only to build those adapters.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use tantra_core::Currency;
use tantra_ledger::performance::store::JournalStore;
use tantra_market_store::{
    BlockDealsProjectionReader, ClassificationsProjectionReader, FuturesContinuousOiReader,
    IndexMembershipProjectionReader, IntradayChainTimeseriesReader, LakehouseDerivativesReader,
    ManifestCommit, ManifestResolver, OpenInterestStore, ParquetOpenInterestStore,
};
use tantra_risk::{GlobalState, RiskEngine, RiskStrictness, SharedRiskEngine};
use tantra_runtime_api::{
    ErrorDetail, LoopSessionSnapshotSummaryDto, StrategyCatalog, TradingState,
};
use tantra_runtime_engine::runtime::market_feed::ports::{
    BarReader, BarRequest, DepthReader, InstrumentMaster, PortResult, QuoteReader,
};
use tantra_runtime_engine::runtime::market_feed::wire::UnixNanos;
use tantra_runtime_engine::runtime::market_feed::{DatasetReader, LiveQuoteStore, ReaderError};

use crate::{
    ApprovalQueue, BacktestExecutor, FilePortfolioStore, OrderLedger, PortfolioRepository,
    ProfileStore, RunService, RunServiceConfig, RunStore, StrategyRegistry,
};

/// Maximum number of refinement loop sessions kept in memory per process.
const MAX_LOOP_SESSIONS: usize = 64;
/// Maximum number of run snapshots retained per loop session.
const MAX_SNAPSHOTS_PER_SESSION: usize = 32;

#[derive(Debug, Default)]
struct LoopSessionEntry {
    next_seq: u64,
    snapshots: Vec<LoopSessionSnapshotSummaryDto>,
}

#[derive(Debug, Default)]
struct LoopSessionStoreInner {
    order: VecDeque<String>,
    sessions: HashMap<String, LoopSessionEntry>,
}

/// Process-scoped bounded FIFO store tracking stateful interactive strategy loop refinement sessions.
#[derive(Clone, Default, Debug)]
pub struct LoopSessionStore {
    inner: Arc<Mutex<LoopSessionStoreInner>>,
}

impl LoopSessionStore {
    /// Creates an empty session store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a strategy loop evaluation or sweep run under `session_id` (allocating a new ID
    /// when `None` or blank) and returns `(session_id, run_seq, previous_snapshot)`.
    pub fn record_run(
        &self,
        session_id: Option<&str>,
        summary: LoopSessionSnapshotSummaryDto,
    ) -> (String, u64, Option<LoopSessionSnapshotSummaryDto>) {
        let sid = session_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("loop-{}", uuid::Uuid::new_v4().simple()));

        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);

        if !guard.sessions.contains_key(&sid) {
            while guard.order.len() >= MAX_LOOP_SESSIONS {
                if let Some(evicted) = guard.order.pop_front() {
                    guard.sessions.remove(&evicted);
                }
            }
            guard.order.push_back(sid.clone());
            guard.sessions.insert(
                sid.clone(),
                LoopSessionEntry {
                    next_seq: 1,
                    snapshots: Vec::new(),
                },
            );
        }

        let entry = guard
            .sessions
            .get_mut(&sid)
            .expect("session entry inserted immediately prior");
        let previous = entry.snapshots.last().cloned();
        let seq = entry.next_seq;
        entry.next_seq = entry.next_seq.saturating_add(1);

        let mut stored = summary;
        stored.session_id = sid.clone();
        stored.run_seq = seq;
        if entry.snapshots.len() >= MAX_SNAPSHOTS_PER_SESSION {
            entry.snapshots.remove(0);
        }
        entry.snapshots.push(stored);

        (sid, seq, previous)
    }

    /// Returns the most recent snapshot stored under `session_id`, if present.
    pub fn latest(&self, session_id: &str) -> Option<LoopSessionSnapshotSummaryDto> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .sessions
            .get(session_id)
            .and_then(|e| e.snapshots.last())
            .cloned()
    }

    /// Number of active sessions currently held in memory.
    pub fn session_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .sessions
            .len()
    }
}

/// A remote operator state deferred behind a local limit halt: (state, reason, origin replica).
pub(crate) type PendingRemoteState = (TradingState, Option<String>, String);

/// Maximum number of `(instrument, timeframe)` series kept in the downloaded-bars overlay.
pub const MAX_DOWNLOADED_SERIES: usize = 64;
/// Maximum bars kept per overlay series (the newest are kept).
pub const MAX_BARS_PER_SERIES: usize = 100_000;

/// Series key: `(canonical_instrument_id, timeframe_str)`.
pub type DownloadedKey = (String, String);

/// In-memory overlay of on-demand downloaded bars (`POST /bars/download`), bounded by
/// [`MAX_DOWNLOADED_SERIES`] and [`MAX_BARS_PER_SERIES`]; the oldest-inserted series is
/// evicted when full.
///
/// Stopgap: yfinance subprocess until tantra-data plan 0013 provides an intraday provider
/// (runtime gap 0067).
#[derive(Debug, Default)]
pub struct DownloadedBars {
    series: BTreeMap<DownloadedKey, Vec<tantra_core::Bar>>,
    order: VecDeque<DownloadedKey>,
}

impl DownloadedBars {
    /// Whether a series exists.
    pub fn contains_key(&self, key: &DownloadedKey) -> bool {
        self.series.contains_key(key)
    }

    /// Bars of one series, if present.
    pub fn get(&self, key: &DownloadedKey) -> Option<&Vec<tantra_core::Bar>> {
        self.series.get(key)
    }

    /// Number of series held.
    pub fn len(&self) -> usize {
        self.series.len()
    }

    /// Whether no series is held.
    pub fn is_empty(&self) -> bool {
        self.series.is_empty()
    }

    /// Merge `bars` into the series `key`: sort, dedup by timestamp, keep the newest
    /// [`MAX_BARS_PER_SERIES`]; evict the oldest-inserted series if a new key would exceed
    /// [`MAX_DOWNLOADED_SERIES`].
    pub fn merge(&mut self, key: DownloadedKey, bars: Vec<tantra_core::Bar>) {
        if !self.series.contains_key(&key) {
            while self.series.len() >= MAX_DOWNLOADED_SERIES {
                let Some(oldest) = self.order.pop_front() else {
                    break;
                };
                self.series.remove(&oldest);
            }
            self.order.push_back(key.clone());
        }
        let entry = self.series.entry(key).or_default();
        entry.extend(bars);
        entry.sort_by_key(|b| b.timestamp);
        entry.dedup_by_key(|b| b.timestamp);
        if entry.len() > MAX_BARS_PER_SERIES {
            let excess = entry.len() - MAX_BARS_PER_SERIES;
            entry.drain(..excess);
        }
    }
}

/// Shared handle to the overlay.
pub type SharedDownloadedBars = Arc<tokio::sync::RwLock<DownloadedBars>>;

/// Bar reader that merges the downloaded-bars overlay over an inner reader.
///
/// Stopgap: yfinance subprocess until tantra-data plan 0013 provides an intraday provider
/// (runtime gap 0067).
pub struct OverlayBarReader {
    /// Underlying (lakehouse or dataset) reader.
    pub inner: Arc<dyn BarReader>,
    /// Downloaded-bars overlay.
    pub overlay: SharedDownloadedBars,
}

#[async_trait::async_trait]
impl BarReader for OverlayBarReader {
    async fn read_bars(&self, request: &BarRequest) -> PortResult<Vec<tantra_core::Bar>> {
        let inner_res = self.inner.read_bars(request).await;
        let spec = request.spec();
        let tf_key = format!("{}:{:?}", spec.step(), spec.aggregation());
        let inst_key = request.instrument().to_string();
        let guard = self.overlay.read().await;
        let Some(extra) = guard.get(&(inst_key, tf_key)) else {
            return inner_res;
        };
        // Only `Unsupported` (the reader holds no such series; the REST layer maps it to 404) is
        // treated as empty; any other error surfaces.
        let mut bars = match inner_res {
            Ok(bars) => bars,
            Err(tantra_runtime_engine::runtime::market_feed::ports::PortError::Unsupported(_)) => {
                Vec::new()
            }
            Err(other) => return Err(other),
        };
        let from_ns = request.from().map(|u| u.as_u64()).unwrap_or(0);
        let to_ns = request.to().map(|u| u.as_u64()).unwrap_or(u64::MAX);
        for b in extra {
            let ts_ns = b.timestamp.timestamp_nanos_opt().unwrap_or(0).max(0) as u64;
            if ts_ns >= from_ns && ts_ns < to_ns {
                bars.push(b.clone());
            }
        }
        bars.sort_by_key(|b| b.timestamp);
        bars.dedup_by_key(|b| b.timestamp);
        Ok(bars)
    }
}

/// App state for REST API.
#[derive(Clone)]
pub struct AppState {
    /// Reference data: which instruments exist.
    pub instruments: Arc<dyn InstrumentMaster>,
    /// Stored historical bars.
    pub bars: Arc<dyn BarReader>,
    /// On-demand downloaded bar overlay merged into `bars`.
    pub downloaded_bars: SharedDownloadedBars,
    /// Latest top-of-book quotes.
    pub quotes: Arc<dyn QuoteReader>,
    /// Order-book depth.
    pub depth: Arc<dyn DepthReader>,
    /// Strategies compiled by `POST /strategies` in this process, one catalog per caller
    /// (gap 0018).
    ///
    /// Session-scoped and in memory: it is a plain pure value from `tantra-api`, not a port,
    /// because it holds no external resource and nothing else implements it. Clones of the
    /// state share it.
    pub strategies: Arc<tantra_runtime_engine::runtime::caller_strategies::CallerStrategies>,
    /// Bounded FIFO store for interactive strategy loop refinement sessions.
    pub strategy_loops: LoopSessionStore,
    /// The run service behind `/backtests` and `/journals`; `None` until a journals root is
    /// configured ([`AppState::with_journals_dir`]).
    pub runs: Option<Arc<RunService>>,
    /// The per-user profile store behind `/profile`; `None` until a profiles directory is
    /// configured ([`AppState::with_profiles_dir`]).
    pub profiles: Option<Arc<ProfileStore>>,
    /// The per-user portfolio store behind `/portfolio`; `None` until a portfolios directory is
    /// configured ([`AppState::with_portfolios_dir`]).
    pub portfolios: Option<Arc<dyn PortfolioRepository>>,
    /// The per-user research-dossier store behind `/research/dossiers` (gap 0041); `None` until
    /// configured ([`AppState::with_dossiers_dir`]).
    pub dossiers: Option<Arc<dyn tantra_runtime_persistence::ResearchDossierRepository>>,
    /// Bounded fan-out of stored dossiers to `/api/v2/stream`; slow sockets see `lagged`.
    pub dossier_events: tokio::sync::broadcast::Sender<crate::dossiers::DossierEvent>,
    /// Bounded fan-out of per-step research progress to `/api/v2/stream` (gap 0047); owner-scoped
    /// at delivery, never persisted.
    pub research_progress: tokio::sync::broadcast::Sender<crate::dossiers::ResearchStepProgress>,
    /// Group-level alpha-alert rules, diff state, events, and digest queues (`tantra-runtime` plan 0007);
    /// `None` until [`AppState::with_database`] or [`AppState::with_alert_store`] is called.
    pub alerts: Option<Arc<dyn tantra_runtime_persistence::AlertStore>>,
    /// Bounded fan-out of live group alert events to `/api/v2/stream`.
    pub alert_events: tokio::sync::broadcast::Sender<tantra_runtime_api::AlertEventDto>,
    /// Reader over the `tantra-data` block/bulk-deal projections (`{root}/catalog/block_deals`)
    /// behind `GET /block-deals`; `None` until configured
    /// ([`AppState::with_block_deals`]).
    pub block_deals: Option<BlockDealsProjectionReader>,
    /// Instrument sector classifications loaded once at boot behind the concentration reads;
    /// empty when absent ([`AppState::with_classifications`]).
    pub classifications: Arc<ClassificationsProjectionReader>,
    /// Point-in-time index/constituent memberships (`reference/index_membership`) behind
    /// `GET /api/v2/universes`; empty when absent ([`AppState::with_universes`]).
    pub universes: Arc<IndexMembershipProjectionReader>,
    /// Optional open-interest snapshot store (`ParquetOpenInterestStore` or
    /// `InMemoryOpenInterestStore`) for option-chain and OI buildup reads.
    oi_store: Option<Arc<dyn OpenInterestStore>>,
    /// Durable intraday option-chain reader behind `GET /options/oi-timeseries` (gap 0046);
    /// the live quote store's ring buffer is the fallback.
    intraday_chain: Option<Arc<dyn IntradayChainTimeseriesReader>>,
    /// Continuous near-month futures OI reader behind `GET /futures/buildup-cycle` (gap 0046).
    futures_oi: Option<Arc<dyn FuturesContinuousOiReader>>,
    /// NDJSON file `PUT /trading-state` appends one record per change to; `None` until
    /// configured ([`AppState::with_operator_journal`]). The state is never restored from it.
    pub operator_journal: Option<PathBuf>,
    /// Optional directory for the hash-chained SEBI order-lifecycle audit journal fanned out
    /// alongside `sebi_audit_ledger` in live execution ([`AppState::with_audit_journal_dir`]).
    pub audit_journal_dir: Option<PathBuf>,
    /// Account currency of the runs (journal fills carry no costs; they are zero in this).
    pub account_currency: Currency,
    /// The pre-trade risk gate every order path checks against (ADR 0018 decision 7, root ADR
    /// 0008). One engine shared by every clone of the state and every chat/MCP tool path;
    /// [`crate::orders::REST_ALGO_ID`] is pre-registered at construction. Limits default to
    /// none; set them with [`AppState::with_risk_limits`]. The REST operator trading state IS
    /// this engine's global state (ADR 0008 §3.5): one kill switch for every path.
    pub risk_engine: SharedRiskEngine,
    /// Durable store the shared gate is snapshotted to; `None` keeps it purely in memory.
    pub(crate) risk_snapshots: Option<tantra_runtime_persistence::RiskSnapshotStore>,
    /// Durable order-ledger rows (runtime gap 0021); `None` keeps the ledger in memory only.
    pub(crate) order_ledger_store:
        Option<Arc<dyn tantra_runtime_persistence::OrderLedgerRepository>>,
    /// Durable operator trading-state event log (gap 0021, plan 0018 E); `None` without a database.
    pub(crate) trading_state_events:
        Option<Arc<dyn tantra_runtime_persistence::TradingStateEventRepository>>,
    /// This replica's id; stamps the events it writes so it skips its own on replay.
    pub(crate) replica_id: Arc<str>,
    /// Highest trading-state event id this replica has seen.
    pub(crate) trading_state_cursor: Arc<std::sync::atomic::AtomicI64>,
    /// The newest operator state another replica asked for while this replica held its own
    /// limit halt (state, reason, origin); applied once that halt lifts (gap 0064).
    pub(crate) pending_remote_state: Arc<std::sync::Mutex<Option<PendingRemoteState>>>,
    /// Serializes snapshot-then-save so an older snapshot can never be written after a newer
    /// one (a stale save would otherwise overwrite a just-persisted halt).
    pub(crate) risk_persist_lock: Arc<tokio::sync::Mutex<()>>,
    /// Wall clock for handlers (gap 0025); the system clock unless a test injects one.
    pub clock: Arc<dyn tantra_runtime_engine::runtime::clock::WallClock>,
    /// Admission for CPU-heavy study handlers (gap 0019).
    pub compute: crate::limits::ComputePool,
    /// Approval queue for order placements (E5-S4).
    ///
    /// When enabled, `POST /orders` is held in the queue until approved by an operator.
    /// Cancel and modify bypass the queue.
    pub approval_queue: Option<Arc<ApprovalQueue>>,
    /// Durable approval queue (runtime gap 0021); the source of truth when set.
    pub(crate) approval_store: Option<Arc<dyn tantra_runtime_persistence::ApprovalRepository>>,
    /// Pending approvals older than this are expired.
    pub(crate) approval_ttl: std::time::Duration,
    /// How long finished orders stay replayable and restorable before the retention pass settles them.
    pub(crate) order_ledger_retention: chrono::Duration,
    /// Trade-performance journal repository backing `/trade-journal/*`. `None` until configured
    /// with [`AppState::with_journal_repository`] (durable) or [`AppState::with_journal_store`]
    /// (in-memory).
    pub journal: Option<Arc<dyn tantra_runtime_persistence::TradeJournalRepository>>,
    /// Saves closed paper trades to `journal`; shut it down after the last fill so queued trades
    /// are written ([`AppState::with_trade_journal_writer`]).
    pub trade_journal_writer: Option<Arc<crate::trade_journal_writer::TradeJournalWriter>>,
    /// Saves every paper fill so open paper lots survive a restart (runtime gap 0058).
    pub paper_fill_writer: Option<Arc<crate::paper_fill_writer::PaperFillWriter>>,
    /// The write ledger every risk-approved placement lands in (E11-S7, ADR 0019
    /// decision 3). `GET /orders` reads it; a restart empties it.
    pub orders: OrderLedger,
    /// The default caller's `tantra-exec-paper` exchange (backed by `paper_accounts` for
    /// [`DEFAULT_USER_ID`](tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID); plan 0005 D1, T14.5).
    pub(crate) exec: tantra_runtime_engine::exec::paper_exchange::ExecGateway,
    /// Per-caller paper accounts (`(OrderLedger, ExecGateway)`), seeded with
    /// `DEFAULT_USER_ID` sharing `orders` and `exec`.
    pub(crate) paper_accounts: tantra_runtime_engine::exec::paper_exchange::CallerPaperAccounts,
    /// The writable store behind `quotes`, when the state was built by `from_reader`.
    live: Option<Arc<LiveQuoteStore>>,
    /// The quote/trade tick source `fill_model = l2` runs match against (ADR 0030); `None`
    /// refuses such runs with `l2_requires_ticks`.
    ticks: Option<Arc<dyn tantra_runtime_engine::runtime::market_feed::ports::TickReader>>,
    /// Execution config the run service's executor is built with (default: bar fills).
    execution: tantra_runtime_engine::strategy::config::ExecutionConfig,
    /// The sending side of the bar ingest channel behind `POST /bars`; `None` until
    /// [`AppState::start_bar_ingest`] (or [`AppState::attach_bar_ingest`]) and again after
    /// [`AppState::stop_bar_ingest`]. Shared by every clone of the state.
    pub(crate) bar_ingest: Arc<Mutex<Option<tokio::sync::mpsc::Sender<tantra_core::Bar>>>>,
    /// Broadcast channel for live market ticks from MarketDataActor.
    /// Zero-polling WebSocket gateway subscribers clone this receiver directly.
    pub market_data_broadcast_tx: Option<tokio::sync::broadcast::Sender<tantra_core::Tick>>,
    /// The local-LLM chat agent runtime behind `GET /ws/chat`; `None` until configured
    /// ([`AppState::with_chat_agent`]), which only happens when a local GGUF model or an
    /// OpenAI-compatible endpoint is configured via environment variables
    /// ([`crate::chat::ChatRuntime::from_config_with_tools`]). The route answers a clear error
    /// rather than
    /// panicking when this is `None`.
    pub chat: Option<Arc<crate::chat::ChatRuntime>>,
    /// The LLM-independent tool runtime behind `/api/v2/mcp` (gap 0045 item 1); `None` until
    /// [`AppState::with_tool_runtime`] or [`AppState::with_chat_agent`] sets it.
    pub tools: Option<Arc<crate::ToolRuntime>>,
    /// The database backing `SqlxSessionStore` for chat session persistence; `None` until
    /// `with_database` (docs/gaps/0006).
    pub database: Option<Arc<tantra_runtime_persistence::Database>>,
    /// Process-scoped in-memory chat session store used by `/api/v2/chat/threads` when neither
    /// `chat` nor `database` is configured.
    chat_sessions: Arc<tantra_agent_chat::InMemorySessionStore>,
    /// The process-scoped ledger repositories (docs/gaps/0006 design decision): the in-memory
    /// `tantra-ledger` account/position/order/ledger repositories plus a FIFO matched-lot
    /// history, populated from the real order/fill flow and read by the chat portfolio/tax
    /// tools through [`LedgerPortfolioReader`](tantra_runtime_engine::chat::chat_adapters::LedgerPortfolioReader). An
    /// empty handle genuinely means "no trading activity in this process" — it is never
    /// fabricated data.
    pub shared_ledger: Arc<tantra_runtime_api::SharedLedger>,
    /// Data root for Lakehouse v3 pinned backtest snapshot resolution and calendars.
    lakehouse_root: Option<PathBuf>,
    /// Resolved Lakehouse v3 commit metadata captured when built via `from_lakehouse_v3`.
    data_commit: Option<ManifestCommit>,
    /// Supervised client for the Python library MCP server (opt-in via
    /// `TANTRA_LIBRARY_MCP_CMD`); `None` makes `/studies/library/*` answer 503.
    library: Option<Arc<tantra_runtime_engine::runtime::library_client::LibraryMcpClient>>,
    /// Prometheus collector for the live actors, served by `GET /metrics` (gap 0022).
    metrics: Arc<tantra_runtime_engine::actors::metrics::MetricsCollector>,
    /// Set when shutdown begins; `/readyz` then answers 503 `draining` (gap 0022).
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// Broadcasts `true` when `begin_drain` is called so open SSE streams close cleanly (gap 0074).
    drain_tx: tokio::sync::watch::Sender<bool>,
    /// Optional live-execution health snapshot checked by `/readyz` (gap 0074).
    live_health: Option<Arc<tokio::sync::RwLock<LiveHealth>>>,
    /// Single-session broker lease gateway (Plan 0028 Phase D4); `None` in paper mode or when
    /// another runtime holds the lease.
    pub session_gateway: Option<Arc<tantra_exec_auth::SessionGateway>>,
    /// Live session lease and egress status reported by `GET /api/v2/session`.
    pub session_status: Arc<tokio::sync::RwLock<tantra_runtime_api::SessionStatusDto>>,
}

/// Snapshot of live-execution health checked by `GET /readyz` (gap 0074).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveHealth {
    /// Whether the live execution supervision tree is healthy.
    pub supervisor_healthy: bool,
    /// Optional feed lag in milliseconds, if a live feed is configured.
    pub feed_lag_ms: Option<u64>,
    /// Maximum allowed feed lag in milliseconds before `/readyz` reports unhealthy.
    pub max_feed_lag_ms: Option<u64>,
}

impl Default for LiveHealth {
    fn default() -> Self {
        Self {
            supervisor_healthy: true,
            feed_lag_ms: None,
            max_feed_lag_ms: None,
        }
    }
}

impl LiveHealth {
    /// Whether live execution is healthy (supervisor healthy and feed lag within limit).
    pub fn is_healthy(&self) -> bool {
        if !self.supervisor_healthy {
            return false;
        }
        if let (Some(lag), Some(max)) = (self.feed_lag_ms, self.max_feed_lag_ms)
            && lag > max
        {
            return false;
        }
        true
    }
}

/// A daily-loss or order-to-trade limit halt blocks a request to `active` or `reducing`.
#[derive(Debug, Clone, Copy)]
pub struct LimitHaltInForce {
    /// The limit that halted trading.
    pub cause: tantra_risk::HaltCause,
}

impl std::fmt::Display for LimitHaltInForce {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a limit halt is in force ({:?})", self.cause)
    }
}

impl std::error::Error for LimitHaltInForce {}

impl AppState {
    /// Creates state from any pair of port implementations.
    pub fn new(
        instruments: Arc<dyn InstrumentMaster>,
        bars: Arc<dyn BarReader>,
        quotes: Arc<dyn QuoteReader>,
        depth: Arc<dyn DepthReader>,
    ) -> Self {
        // No lakehouse here, so no reference data: start Permissive. Bootstrap loads bands and
        // freeze limits from the lakehouse root and upgrades the gate to fail-closed.
        let mut engine = RiskEngine::default();
        let mut limits = engine.limits().clone();
        limits.strictness = RiskStrictness::Permissive;
        engine.set_limits(limits);
        engine.register_algo_by(
            &tantra_risk::OperatorId::service("rest-orders"),
            &tantra_core::AlgoId::new(crate::orders::REST_ALGO_ID),
            // Gap 0025: runs before a clock can be injected, so this stays the system clock.
            chrono::Utc::now(),
        );
        let orders = OrderLedger::default();
        let exec = tantra_runtime_engine::exec::paper_exchange::ExecGateway::default_sim();
        let paper_accounts =
            tantra_runtime_engine::exec::paper_exchange::CallerPaperAccounts::seeded(
                tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID,
                orders.clone(),
                exec.clone(),
            );
        let downloaded_bars = Arc::new(tokio::sync::RwLock::new(DownloadedBars::default()));
        let bars: Arc<dyn BarReader> = Arc::new(OverlayBarReader {
            inner: bars,
            overlay: Arc::clone(&downloaded_bars),
        });
        Self {
            instruments,
            bars,
            downloaded_bars,
            quotes,
            depth,
            strategies: Arc::default(),
            strategy_loops: LoopSessionStore::new(),
            runs: None,
            profiles: None,
            portfolios: None,
            dossiers: None,
            dossier_events: tokio::sync::broadcast::channel(
                crate::dossiers::DOSSIER_EVENT_CAPACITY,
            )
            .0,
            research_progress: tokio::sync::broadcast::channel(
                crate::dossiers::RESEARCH_PROGRESS_CAPACITY,
            )
            .0,
            alerts: None,
            alert_events: tokio::sync::broadcast::channel(128).0,
            block_deals: None,
            classifications: Arc::default(),
            universes: Arc::default(),
            oi_store: None,
            intraday_chain: None,
            futures_oi: None,
            operator_journal: None,
            audit_journal_dir: None,
            account_currency: Currency::Inr,
            // `tantra_runtime_api::TradingState` has no `Default` (ADR 0018 enumerates three
            // operator states with no "untouched" one); `Active` is the sensible start.
            risk_engine: SharedRiskEngine::new(engine),
            risk_snapshots: None,
            order_ledger_store: None,
            trading_state_events: None,
            replica_id: Arc::from(uuid::Uuid::new_v4().to_string()),
            trading_state_cursor: Arc::default(),
            pending_remote_state: Arc::default(),
            risk_persist_lock: Arc::default(),
            compute: crate::limits::ComputePool::default(),
            clock: Arc::new(tantra_runtime_engine::runtime::clock::SystemWallClock),
            approval_queue: None,
            approval_store: None,
            approval_ttl: crate::approvals::DEFAULT_APPROVAL_TTL,
            order_ledger_retention: crate::order_persistence::ORDER_LEDGER_RETENTION,
            journal: None,
            trade_journal_writer: None,
            paper_fill_writer: None,
            orders: orders.clone(),
            exec: exec.clone(),
            paper_accounts,
            live: None,
            ticks: None,
            execution: tantra_runtime_engine::strategy::config::ExecutionConfig::default(),
            bar_ingest: Arc::default(),
            market_data_broadcast_tx: None,
            chat: None,
            tools: None,
            database: None,
            chat_sessions: Arc::new(tantra_agent_chat::InMemorySessionStore::new()),
            shared_ledger: Arc::new(tantra_runtime_api::SharedLedger::new()),
            lakehouse_root: None,
            data_commit: None,
            library: None,
            // A fresh private registry holds a fixed, distinct set of names: registration
            // cannot collide, so this is infallible in practice.
            #[allow(clippy::expect_used)]
            metrics: Arc::new(
                tantra_runtime_engine::actors::metrics::MetricsCollector::new()
                    .expect("fresh prometheus registry accepts the fixed metric set"),
            ),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            drain_tx: tokio::sync::watch::channel(false).0,
            live_health: None,
            session_gateway: None,
            session_status: Arc::new(tokio::sync::RwLock::new(
                tantra_runtime_api::SessionStatusDto::default(),
            )),
        }
    }

    /// Attach a live-execution health snapshot handle checked by `GET /readyz` (gap 0074).
    pub fn with_live_health(mut self, health: Arc<tokio::sync::RwLock<LiveHealth>>) -> Self {
        self.live_health = Some(health);
        self
    }

    /// Borrow the live-execution health snapshot handle, if attached.
    pub fn live_health(&self) -> Option<&Arc<tokio::sync::RwLock<LiveHealth>>> {
        self.live_health.as_ref()
    }

    /// Attach a live single-session [`SessionGateway`](tantra_exec_auth::SessionGateway).
    pub fn with_session_gateway(mut self, gateway: Arc<tantra_exec_auth::SessionGateway>) -> Self {
        self.session_gateway = Some(gateway);
        self
    }

    /// Set the initial [`SessionStatusDto`](tantra_runtime_api::SessionStatusDto).
    pub fn with_session_status(mut self, status: tantra_runtime_api::SessionStatusDto) -> Self {
        self.session_status = Arc::new(tokio::sync::RwLock::new(status));
        self
    }

    /// Snapshot the current session lease and egress status, reflecting live
    /// [`GatewayState`](tantra_exec_auth::GatewayState) transitions.
    pub async fn current_session_status(&self) -> tantra_runtime_api::SessionStatusDto {
        let mut status = self.session_status.read().await.clone();
        if let Some(gw) = &self.session_gateway {
            match gw.state() {
                tantra_exec_auth::GatewayState::Active(g) => {
                    status.active = true;
                    status.epoch = Some(g.epoch);
                    status.state = "active".to_string();
                }
                tantra_exec_auth::GatewayState::RenewFailed(g) => {
                    status.active = false;
                    status.epoch = Some(g.epoch);
                    status.state = "renew_failed".to_string();
                }
                tantra_exec_auth::GatewayState::Expired => {
                    status.active = false;
                    status.epoch = None;
                    status.state = "expired".to_string();
                }
            }
        }
        status
    }

    /// The metrics collector `GET /metrics` serves.
    pub fn metrics(&self) -> &Arc<tantra_runtime_engine::actors::metrics::MetricsCollector> {
        &self.metrics
    }

    /// Marks the server as draining: `/readyz` turns 503 and open SSE streams emit
    /// `event: shutdown` and close cleanly (gap 0074).
    pub fn begin_drain(&self) {
        self.draining
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = self.drain_tx.send(true);
    }

    /// Whether shutdown has begun.
    pub fn is_draining(&self) -> bool {
        self.draining.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Subscribe to the drain signal; resolves when [`Self::begin_drain`] is called.
    pub fn subscribe_drain(&self) -> tokio::sync::watch::Receiver<bool> {
        self.drain_tx.subscribe()
    }

    /// Attach the live market data broadcast channel from MarketDataActor / Supervisor.
    pub fn with_market_data_broadcast(
        mut self,
        tx: tokio::sync::broadcast::Sender<tantra_core::Tick>,
    ) -> Self {
        self.market_data_broadcast_tx = Some(tx);
        self
    }

    /// Subscribe to the live market data broadcast stream if attached.
    pub fn subscribe_market_data(
        &self,
    ) -> Option<tokio::sync::broadcast::Receiver<tantra_core::Tick>> {
        self.market_data_broadcast_tx
            .as_ref()
            .map(|tx| tx.subscribe())
    }

    /// The writable live-quote store `quotes` reads, if this state has one.
    ///
    /// `from_reader` and `from_parquet_dir` build it; `AppState::new` with caller-supplied
    /// ports has none. The bar pump writes each bar here before advancing the market.
    pub fn live_quotes(&self) -> Option<&Arc<LiveQuoteStore>> {
        self.live.as_ref()
    }

    /// Attaches an open-interest snapshot store for option-chain and OI buildup queries.
    pub fn with_oi_store(mut self, store: Arc<dyn OpenInterestStore>) -> Self {
        self.oi_store = Some(store);
        self
    }

    /// Attaches the lakehouse-backed derivatives readers (`derivatives/intraday_chain`,
    /// `derivatives/futures_continuous_oi`, plus the legacy hive layouts) rooted at `root`.
    pub fn with_derivatives_lakehouse(mut self, root: &Path) -> Self {
        self.attach_derivatives_lakehouse(root);
        self
    }

    fn attach_derivatives_lakehouse(&mut self, root: &Path) {
        let reader = Arc::new(LakehouseDerivativesReader::new(root));
        self.intraday_chain = Some(reader.clone());
        self.futures_oi = Some(reader);
    }

    /// Overrides the durable intraday option-chain reader.
    pub fn with_intraday_chain_reader(
        mut self,
        reader: Arc<dyn IntradayChainTimeseriesReader>,
    ) -> Self {
        self.intraday_chain = Some(reader);
        self
    }

    /// Overrides the continuous futures OI reader.
    pub fn with_futures_oi_reader(mut self, reader: Arc<dyn FuturesContinuousOiReader>) -> Self {
        self.futures_oi = Some(reader);
        self
    }

    /// Intraday chain readers in priority order: durable first, live ring buffer second.
    pub fn intraday_chain_readers(
        &self,
    ) -> Vec<(
        tantra_runtime_api::derivatives_lab::DerivativesSource,
        Arc<dyn IntradayChainTimeseriesReader>,
    )> {
        use tantra_runtime_api::derivatives_lab::DerivativesSource;
        let mut out: Vec<(DerivativesSource, Arc<dyn IntradayChainTimeseriesReader>)> = Vec::new();
        if let Some(r) = &self.intraday_chain {
            out.push((DerivativesSource::Lakehouse, Arc::clone(r)));
        }
        if let Some(live) = &self.live {
            out.push((DerivativesSource::LiveBuffer, live.clone()));
        }
        out
    }

    /// The continuous futures OI reader, when configured.
    pub fn futures_oi_reader(&self) -> Option<&Arc<dyn FuturesContinuousOiReader>> {
        self.futures_oi.as_ref()
    }

    /// Configured open-interest snapshot store, when available.
    pub fn oi_store(&self) -> Option<&Arc<dyn OpenInterestStore>> {
        self.oi_store.as_ref()
    }

    /// Configured Lakehouse/catalog root directory when constructed from a data directory.
    pub fn lakehouse_root(&self) -> Option<&Path> {
        self.lakehouse_root.as_deref()
    }

    /// Resolved Lakehouse v3 commit metadata at startup, if any.
    pub fn data_commit(&self) -> Option<&ManifestCommit> {
        self.data_commit.as_ref()
    }

    /// Injects the wall clock handlers read (tests use a fixed clock).
    pub fn with_clock(
        mut self,
        clock: Arc<dyn tantra_runtime_engine::runtime::clock::WallClock>,
    ) -> Self {
        self.exec = self.exec.clone().with_clock(Arc::clone(&clock));
        self.paper_accounts = self.paper_accounts.clone().with_clock(Arc::clone(&clock));
        self.clock = clock;
        self
    }

    /// Bounds concurrent CPU-heavy study handlers to `slots`.
    pub fn with_compute_slots(mut self, slots: usize) -> Self {
        self.compute = crate::limits::ComputePool::new(slots);
        self
    }

    /// Replaces the strategy catalog (seeded for the default user).
    pub fn with_strategies(mut self, strategies: StrategyCatalog) -> Self {
        self.strategies = Arc::new(
            tantra_runtime_engine::runtime::caller_strategies::CallerStrategies::seeded(
                tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID,
                strategies,
            ),
        );
        self
    }

    /// Attaches the local-LLM chat agent runtime behind `GET /ws/chat`. Call it at start-up
    /// ([`crate::bootstrap::prepare_server`]) with
    /// [`crate::chat::ChatRuntime::from_config_with_tools`]'s
    /// result; leave it unset (the default `None`) to serve `/ws/chat` with a clear
    /// "not configured" error instead of a working chat agent.
    pub fn with_chat_agent(mut self, chat: crate::chat::ChatRuntime) -> Self {
        if self.tools.is_none() {
            self.tools = Some(chat.tools());
        }
        self.chat = Some(Arc::new(chat));
        self
    }

    /// Attaches the LLM-independent [`crate::ToolRuntime`] served on `/api/v2/mcp`.
    pub fn with_tool_runtime(mut self, tools: Arc<crate::ToolRuntime>) -> Self {
        self.tools = Some(tools);
        self
    }

    /// Attaches the durable store the shared risk gate snapshots to (see
    /// [`AppState::restore_risk_snapshot`] and [`AppState::persist_risk_snapshot`]).
    pub fn with_risk_snapshots(
        mut self,
        store: tantra_runtime_persistence::RiskSnapshotStore,
    ) -> Self {
        self.risk_snapshots = Some(store);
        self
    }

    /// The paper account (ledger and exchange) of `caller`, created on first use.
    ///
    /// # Errors
    /// When the account table is full.
    pub fn paper_account(
        &self,
        caller: &str,
    ) -> Result<tantra_runtime_engine::exec::paper_exchange::PaperAccount, ErrorDetail> {
        self.paper_accounts.for_caller(caller)
    }

    /// Ensures `order_id` is not claimed by a caller other than `owner`.
    ///
    /// # Errors
    /// `Conflict` when another caller owns the id.
    pub fn check_client_order_id(&self, order_id: &str, owner: &str) -> Result<(), ErrorDetail> {
        self.paper_accounts.check_client_order_id(order_id, owner)
    }

    /// Attaches the durable order-ledger store (runtime gap 0021).
    pub fn with_order_ledger_store(
        mut self,
        store: Arc<dyn tantra_runtime_persistence::OrderLedgerRepository>,
    ) -> Self {
        self.order_ledger_store = Some(store);
        self
    }

    /// Attaches the durable trading-state event log (gap 0021, plan 0018 E).
    pub fn with_trading_state_events(
        mut self,
        store: Arc<dyn tantra_runtime_persistence::TradingStateEventRepository>,
    ) -> Self {
        self.trading_state_events = Some(store);
        self
    }

    /// This replica's id in the trading-state event log.
    pub fn replica_id(&self) -> &str {
        &self.replica_id
    }

    /// Whether risk gate snapshots are persisted.
    pub fn risk_persistence_enabled(&self) -> bool {
        self.risk_snapshots.is_some()
    }

    /// Attaches the database the chat agent persists sessions to
    /// (docs/gaps/0006): when set, `ChatRuntime::from_config_with_tools` uses
    /// `SqlxSessionStore` instead of the in-memory store. Also auto-attaches
    /// [`tantra_runtime_persistence::SqlxAlertStore`] when no alert store is set.
    pub fn with_database(mut self, database: tantra_runtime_persistence::Database) -> Self {
        let db = Arc::new(database);
        if self.alerts.is_none() {
            self.alerts = Some(Arc::new(tantra_runtime_persistence::SqlxAlertStore::new(
                db.as_ref(),
            )));
        }
        self.database = Some(db);
        self
    }

    /// Attaches a custom [`tantra_runtime_persistence::AlertStore`] backing `/api/v2/alerts/*`.
    pub fn with_alert_store(
        mut self,
        store: Arc<dyn tantra_runtime_persistence::AlertStore>,
    ) -> Self {
        self.alerts = Some(store);
        self
    }

    /// Configures the directory for the hash-chained SEBI order-lifecycle audit journal.
    pub fn with_audit_journal_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.audit_journal_dir = Some(dir.into());
        self
    }

    /// Returns the [`tantra_agent_core::ports::SessionStore`] backing `/api/v2/chat/threads`
    /// and `/ws/chat` (preferring the active `ChatRuntime` store, then SQLx over `database`,
    /// then the process-scoped in-memory store).
    pub fn chat_session_store(&self) -> Arc<dyn tantra_agent_core::ports::SessionStore> {
        if let Some(chat) = self.chat.as_ref() {
            return chat.session_store();
        }
        if let Some(db) = self.database.as_ref() {
            return Arc::new(tantra_runtime_persistence::SqlxSessionStore::new(
                db.as_ref(),
            ));
        }
        Arc::clone(&self.chat_sessions) as Arc<dyn tantra_agent_core::ports::SessionStore>
    }

    /// Enables the approval queue for order placements (E5-S4).
    ///
    /// When enabled, `POST /orders` is held in the queue until approved by an operator.
    /// Cancel and modify bypass the queue. `max_size` bounds the queue (default 100).
    pub fn with_approval_queue(mut self, max_size: usize) -> Self {
        self.approval_queue = Some(Arc::new(ApprovalQueue::new(max_size)));
        self
    }

    /// Attaches the durable approval store; it replaces the in-memory queue as the source of
    /// truth (the queue still bounds the pending count).
    pub fn with_approval_store(
        mut self,
        store: Arc<dyn tantra_runtime_persistence::ApprovalRepository>,
    ) -> Self {
        self.approval_store = Some(store);
        self
    }

    /// Sets how long finished orders stay replayable and restorable.
    pub fn with_order_ledger_retention(mut self, retention: chrono::Duration) -> Self {
        self.order_ledger_retention = retention;
        self
    }

    /// Sets how long a placement may wait for an operator before it expires.
    pub fn with_approval_ttl(mut self, ttl: std::time::Duration) -> Self {
        self.approval_ttl = ttl;
        self
    }

    /// Configures the trade-journal repository backing `/trade-journal/*` (annotations,
    /// metrics, calendar, comparison), e.g. the SQL store.
    pub fn with_journal_repository(
        mut self,
        repo: Arc<dyn tantra_runtime_persistence::TradeJournalRepository>,
    ) -> Self {
        self.journal = Some(repo);
        self
    }

    /// Saves every paper fill through `writer` (runtime gap 0058); replay saved fills first with
    /// [`AppState::replay_paper_fills`].
    pub fn with_paper_fill_writer(
        mut self,
        writer: Arc<crate::paper_fill_writer::PaperFillWriter>,
    ) -> Self {
        let ledger = self.shared_ledger.as_ref().clone();
        self.shared_ledger = Arc::new(ledger.with_fill_sink(writer.clone()));
        self.paper_fill_writer = Some(writer);
        self
    }

    /// Replays saved paper fills into the shared ledger, oldest first, so open paper lots survive a
    /// restart (runtime gap 0058). Call before any sink is attached. Returns how many fills were replayed.
    pub async fn replay_paper_fills(
        &self,
        repo: &dyn tantra_runtime_persistence::PaperFillRepository,
    ) -> Result<usize, tantra_runtime_persistence::PaperFillStoreError> {
        let mut after = 0_i64;
        let mut replayed = 0_usize;
        loop {
            let page = repo.load_page(after, 10_000).await?;
            let Some((last, _)) = page.last() else {
                return Ok(replayed);
            };
            after = *last;
            for (_, fill) in &page {
                self.shared_ledger.record_fill(fill);
                replayed += 1;
            }
        }
    }

    /// Reports every paper lot closed from now on to `writer`. Call before cloning
    /// `shared_ledger`: handles taken earlier do not report.
    pub fn with_trade_journal_writer(
        mut self,
        writer: Arc<crate::trade_journal_writer::TradeJournalWriter>,
    ) -> Self {
        let ledger = self.shared_ledger.as_ref().clone();
        self.shared_ledger = Arc::new(ledger.with_closed_lot_sink(writer.clone()));
        self.trade_journal_writer = Some(writer);
        self
    }

    /// Configures the in-memory trade-performance journal store backing
    /// `/trade-journal/*`, seeded as the default user's partition.
    pub fn with_journal_store(mut self, store: JournalStore) -> Self {
        self.journal = Some(Arc::new(crate::trade_journal::CallerJournals::seeded(
            tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID,
            store,
        )));
        self
    }

    /// Replaces the paper exchange behind the order routes with `exchange` (clears whatever it
    /// was tracking as working orders and simulated holdings). Lazily created per-caller
    /// paper exchanges start with the same initial cash.
    pub fn with_execution_sim(mut self, exchange: tantra_exec_paper::PaperExchange) -> Self {
        let initial_cash = exchange.cash();
        self.exec =
            tantra_runtime_engine::exec::paper_exchange::ExecGateway::with_exchange(exchange)
                .with_clock(Arc::clone(&self.clock));
        self.paper_accounts =
            tantra_runtime_engine::exec::paper_exchange::CallerPaperAccounts::seeded_with_cash(
                tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID,
                self.orders.clone(),
                self.exec.clone(),
                initial_cash,
            )
            .with_clock(Arc::clone(&self.clock));
        self
    }

    /// Advances the market: feeds `bars` (ascending `ts_event`) to every caller's paper
    /// exchange and records them for lazily activated accounts.
    ///
    /// Market orders fill when the exchange has feed depth (from a bar or a resting
    /// participant), resting limits fill once a bar crosses them, and armed stops trigger on
    /// last-price breach; each fill, rejection or cancel updates the matching ledger row (so
    /// [`OrderLedger::position`] follows). This is the hook a live bar feed calls; event time
    /// is the bars' `ts_event`, never the wall clock.
    pub fn advance_market(&self, bars: &[tantra_core::Bar]) -> Result<(), ErrorDetail> {
        self.paper_accounts.advance_all(&self.shared_ledger, bars)
    }

    /// Squares off open positions across every materialized caller paper account.
    pub(crate) fn mis_square_off(&self, at: chrono::DateTime<chrono::Utc>) -> usize {
        self.paper_accounts
            .mis_square_off_all(&self.shared_ledger, at)
    }

    /// Sets the operator trading state the write routes evaluate against.
    ///
    /// The state is the shared risk gate's global state (ADR 0008 §3.5), so it applies to every
    /// clone. Call it while building the state.
    pub fn with_trading_state(self, state: TradingState) -> Self {
        self.set_trading_state_with_reason(state, Some("trading state configured at startup"));
        self
    }

    /// The operator trading state in force right now, derived from the shared gate.
    pub fn trading_state(&self) -> TradingState {
        self.risk_engine.read(|e| match e.global_state() {
            GlobalState::Active => TradingState::Active,
            GlobalState::ReduceOnly => TradingState::Reducing,
            GlobalState::Halted { .. } => TradingState::Halted,
        })
    }

    /// Sets the operator trading state for every clone of this state and returns the previous
    /// one. Setting the current state again changes nothing. A request the gate refuses (a
    /// limit halt is in force) is logged and leaves the state as it was.
    pub fn set_trading_state(&self, state: TradingState) -> TradingState {
        self.set_trading_state_with_reason(state, None)
    }

    /// As [`AppState::set_trading_state`], recording `reason` on a halt.
    pub fn set_trading_state_with_reason(
        &self,
        state: TradingState,
        reason: Option<&str>,
    ) -> TradingState {
        let operator = tantra_risk::OperatorId::service("app-state");
        match self.apply_trading_state(state, reason, &operator, false) {
            Ok((previous, _)) => previous,
            Err(refused) => {
                tracing::warn!(error = %refused, "trading state change refused");
                self.trading_state()
            }
        }
    }

    /// Applies the operator trading state and returns the previous one and whether anything
    /// changed. A halt requested while the gate holds a limit halt (daily loss or another
    /// limit) is recorded as the operator's, so a new trading day does not lift it; that counts
    /// as a change although the state stays `Halted`. A halt requested while already under an
    /// operator halt changes nothing.
    ///
    /// While a limit halt is in force, `Active` and `Reducing` are refused with
    /// [`LimitHaltInForce`] unless `override_limit_halt` lifts the limit halts first.
    ///
    /// # Errors
    /// [`LimitHaltInForce`] when a limit halt blocks the request.
    pub fn apply_trading_state(
        &self,
        state: TradingState,
        reason: Option<&str>,
        operator: &tantra_risk::OperatorId,
        override_limit_halt: bool,
    ) -> Result<(TradingState, bool), LimitHaltInForce> {
        let now = self.clock.now();
        self.risk_engine.with(|e| {
            let current = |e: &RiskEngine| match e.global_state() {
                GlobalState::Active => TradingState::Active,
                GlobalState::ReduceOnly => TradingState::Reducing,
                GlobalState::Halted { .. } => TradingState::Halted,
            };
            let previous = current(e);
            let limit_cause = e
                .global_halt_cause()
                .filter(|c| tantra_risk::HaltCause::is_limit(*c));
            let mut changed = previous != state;
            if let (Some(cause), TradingState::Active | TradingState::Reducing) =
                (limit_cause, state)
            {
                if !override_limit_halt {
                    return Err(LimitHaltInForce { cause });
                }
                for c in e.resume_limit_halts_by(operator, now) {
                    tracing::info!(change = ?c, "limit halt lifted by operator override");
                }
                changed = true;
            }
            if state == TradingState::Halted {
                if changed {
                    e.halt_global(reason.unwrap_or("operator halted trading"), now);
                } else if limit_cause.is_some() {
                    e.halt_global(reason.unwrap_or("operator halted trading"), now);
                    changed = true;
                }
            } else if current(e) != state {
                match state {
                    TradingState::Reducing => {
                        let c = e.set_reduce_only_by(operator, now);
                        tracing::info!(change = ?c, "reduce-only set");
                    }
                    _ => match e.resume_global_by(operator, now) {
                        Ok(c) => tracing::info!(change = ?c, "global trading resumed"),
                        Err(_) => {
                            return Err(LimitHaltInForce {
                                cause: limit_cause.unwrap_or(tantra_risk::HaltCause::LimitBreach),
                            });
                        }
                    },
                }
            }
            Ok((previous, changed))
        })
    }

    /// Sets the risk limits the order routes enforce (ADR 0018), e.g. `price_collar_bps`.
    pub fn with_risk_limits(self, limits: tantra_risk::RiskLimits) -> Self {
        self.risk_engine.with(|e| e.set_limits(limits));
        self
    }

    /// Sets the tick source L2 backtests read (call before [`AppState::with_journals_dir`]).
    #[must_use]
    pub fn with_tick_reader(
        mut self,
        ticks: Arc<dyn tantra_runtime_engine::runtime::market_feed::ports::TickReader>,
    ) -> Self {
        self.ticks = Some(ticks);
        self
    }

    /// Sets the execution config (fill model) the backtest executor runs with (call before
    /// [`AppState::with_journals_dir`]). `fill_model = l2` needs [`AppState::with_tick_reader`].
    #[must_use]
    pub fn with_execution(
        mut self,
        execution: tantra_runtime_engine::strategy::config::ExecutionConfig,
    ) -> Self {
        self.execution = execution;
        self
    }

    /// Serves runs from `service` (tests inject a deterministic executor this way).
    pub fn with_run_service(mut self, service: RunService) -> Self {
        self.runs = Some(Arc::new(service));
        self
    }

    /// Starts the run service over the journals root `dir`: recovers and prunes it (blocking
    /// file I/O, once), then runs backtests over this state's bar reader and strategy catalog.
    ///
    /// Call it once at start-up, never from a request handler. `AppState::default()` has no
    /// journals root and so scans nothing.
    pub fn with_journals_dir(
        mut self,
        dir: &Path,
        config: RunServiceConfig,
    ) -> Result<Self, ErrorDetail> {
        let registry = StrategyRegistry::builtin();
        // `BacktestExecutor` is typed over the canonical, zero-I/O `tantra_core::BarReader`/
        // `TickReader` (ADR 0018 decision 7's port vocabulary), not the async `tantra-feed`
        // ports `self.bars`/`self.ticks` actually are (`market.rs`/`screener.rs` still read
        // bars through those, with `.await`, so those fields cannot change type). The
        // `SyncBarReader`/`SyncTickReader` adapters bridge the two by blocking on the async
        // call: the run workers are plain threads (see `service.rs`) and the reads are
        // in-memory, so blocking is safe.
        let bars: Arc<dyn tantra_core::BarReader + Send + Sync> = Arc::new(SyncBarReader {
            inner: self.bars.clone(),
        });
        let mut executor =
            BacktestExecutor::new(bars, registry.clone()).with_execution(self.execution.clone());
        if let Some(root) = &self.lakehouse_root {
            executor = executor.with_catalog_root(root);
        }
        if let Some(commit) = &self.data_commit {
            executor = executor.with_default_commit(commit.clone());
        }
        if let Some(ticks) = &self.ticks {
            let ticks: Arc<dyn tantra_core::TickReader + Send + Sync> = Arc::new(SyncTickReader {
                inner: ticks.clone(),
            });
            executor = executor.with_tick_reader(ticks);
        }
        self.account_currency = executor.account_currency()?;
        let service = RunService::start(
            Arc::new(RunStore::system(dir.to_path_buf())),
            Arc::new(executor),
            self.strategies.clone(),
            registry,
            config,
        );
        self.runs = Some(Arc::new(service));
        Ok(self)
    }

    /// Serves `/profile` from one JSON file per user under `dir` (created on first write).
    pub fn with_profiles_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.profiles = Some(Arc::new(ProfileStore::new(dir)));
        self
    }

    /// Serves `/portfolio` from one JSON file per user under `dir` (created on first write).
    ///
    /// Run one `tantra serve` per portfolios directory: the store's lock is in-process only
    /// (ADR 0032 §5).
    pub fn with_portfolios_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.portfolios = Some(Arc::new(FilePortfolioStore::new(dir)));
        self
    }

    /// Serves `/research/dossiers` from one JSON file per dossier under `dir` (gap 0041).
    #[must_use]
    pub fn with_dossiers_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.dossiers = Some(Arc::new(crate::FileDossierStore::new(dir)));
        self
    }

    /// Serves `/research/dossiers` from `repo`, replacing any earlier store.
    #[must_use]
    pub fn with_dossier_repository(
        mut self,
        repo: Arc<dyn tantra_runtime_persistence::ResearchDossierRepository>,
    ) -> Self {
        self.dossiers = Some(repo);
        self
    }

    /// Serves `/portfolio` from `repo` (e.g. the SQL-backed `SqlxPortfolioStore`), replacing any
    /// file-backed store.
    pub fn with_portfolio_repository(mut self, repo: Arc<dyn PortfolioRepository>) -> Self {
        self.portfolios = Some(repo);
        self
    }

    /// Serves `/block-deals` from the `tantra-data` block/bulk-deal projections
    /// under `{root}/catalog/block_deals` (closes `tantra-data/docs/gaps/0005`).
    pub fn with_block_deals(mut self, root: &std::path::Path) -> Self {
        self.block_deals = Some(BlockDealsProjectionReader::new(root));
        self
    }

    /// Attaches the classifications reader behind the concentration reads.
    pub fn with_classifications(mut self, reader: ClassificationsProjectionReader) -> Self {
        self.classifications = Arc::new(reader);
        self
    }

    /// Attaches the index-membership reader behind `GET /api/v2/universes`.
    pub fn with_universes(mut self, reader: IndexMembershipProjectionReader) -> Self {
        self.universes = Arc::new(reader);
        self
    }

    /// Attaches the library MCP client behind `/studies/library/*`, `/studies/indicators/compute`
    /// and `/studies/signal-study`.
    pub fn with_library_client(
        mut self,
        client: Arc<tantra_runtime_engine::runtime::library_client::LibraryMcpClient>,
    ) -> Self {
        self.library = Some(client);
        self
    }

    /// The library MCP client, when configured.
    pub fn library(
        &self,
    ) -> Option<&Arc<tantra_runtime_engine::runtime::library_client::LibraryMcpClient>> {
        self.library.as_ref()
    }

    /// Configures a Lakehouse / catalog root directory for projection readers and calendars.
    pub fn with_lakehouse_root(mut self, root: impl Into<PathBuf>) -> Self {
        let root: PathBuf = root.into();
        if self.intraday_chain.is_none() && self.futures_oi.is_none() {
            self.attach_derivatives_lakehouse(&root);
        }
        self.lakehouse_root = Some(root);
        self
    }

    /// Appends one NDJSON record per `PUT /trading-state` change to `path` (created on first
    /// change). Off by default. The journal is a record, not a source of truth: the state is
    /// never restored from it at start-up (ADR 0015, explicit runtime).
    pub fn with_operator_journal(mut self, path: impl Into<PathBuf>) -> Self {
        self.operator_journal = Some(path.into());
        self
    }

    /// Graceful shutdown of the run service (ADR 0017 decision 5): stops admitting, cancels
    /// pending runs, waits out the grace period. Blocking; `None` when there is no service.
    pub fn shutdown_runs(&self) -> Option<crate::ShutdownReport> {
        self.runs.as_ref().map(|runs| runs.shutdown())
    }

    /// Replaces the strategy catalog (for a non-default capacity).
    pub fn with_strategy_catalog(mut self, catalog: StrategyCatalog) -> Self {
        self.strategies = Arc::new(
            tantra_runtime_engine::runtime::caller_strategies::CallerStrategies::seeded(
                tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID,
                catalog,
            ),
        );
        self
    }

    /// Creates state serving every port from one [`DatasetReader`], except `quotes`, which is
    /// a [`LiveQuoteStore`] over it so a live feed can refresh the latest quote.
    ///
    /// This is the constructor for tests: build a reader over an in-memory
    /// `Dataset` and no file or network is touched.
    pub fn from_reader(reader: DatasetReader) -> Self {
        let reader = Arc::new(reader);
        let live = Arc::new(LiveQuoteStore::new(reader.clone()));
        let mut state = Self::new(reader.clone(), reader.clone(), live.clone(), reader);
        state.live = Some(live);
        state
    }

    /// Creates state serving the `SYMBOL.EXCHANGE.parquet` files in `dir`.
    ///
    /// Blocks on I/O; call it once at start-up. A missing or unreadable
    /// directory is an error rather than an empty catalogue.
    pub fn from_parquet_dir(dir: &Path) -> Result<Self, ReaderError> {
        DatasetReader::from_parquet_dir(dir).map(Self::from_reader)
    }

    /// Creates state serving the `tantra-data` bar catalog under `root`
    /// (`{root}/catalog/{TF}/{EXCHANGE}/{SYMBOL}/*.parquet`), every timeframe it holds.
    ///
    /// Bars come from [`CatalogBars`](tantra_runtime_engine::runtime::catalog::CatalogBars); instruments, quotes and
    /// depth from each instrument's most recent slice, with `quotes` a [`LiveQuoteStore`] over
    /// it as in [`AppState::from_reader`]. Blocks on I/O; call it once at start-up.
    pub fn from_catalog_dir(root: &Path) -> Result<Self, crate::CatalogLoadError> {
        let (bars, listing) = tantra_runtime_engine::runtime::catalog::load_catalog(root)?;
        let listing = Arc::new(listing);
        let live = Arc::new(LiveQuoteStore::new(listing.clone()));
        let mut state = Self::new(listing.clone(), Arc::new(bars), live.clone(), listing);
        state.live = Some(live);
        state.lakehouse_root = Some(root.to_path_buf());
        state.attach_derivatives_lakehouse(root);
        if let Ok(oi) = ParquetOpenInterestStore::open(root) {
            state.oi_store = Some(Arc::new(oi));
        }
        if let Ok(universes) = IndexMembershipProjectionReader::open(root) {
            state.universes = Arc::new(universes);
        }
        Ok(state)
    }

    /// Creates state serving a Lakehouse v3 catalog under `root` (`refs/`, `commits/`,
    /// `trees/`, `objects/`, `views/`, plus `reference/aliases`), resolved at `reference` (or
    /// `refs/heads/main` when `None`). Blocks on I/O; call it once at start-up.
    pub fn from_lakehouse_v3(
        root: &Path,
        reference: Option<&str>,
    ) -> Result<Self, crate::CatalogLoadError> {
        let (bars, listing, commit) =
            tantra_runtime_engine::runtime::catalog::load_lakehouse_v3(root, reference)?;
        let listing = Arc::new(listing);
        let live = Arc::new(LiveQuoteStore::new(listing.clone()));
        let mut state = Self::new(listing.clone(), Arc::new(bars), live.clone(), listing);
        state.live = Some(live);
        state.lakehouse_root = Some(root.to_path_buf());
        state.attach_derivatives_lakehouse(root);
        state.data_commit = commit;
        if let Ok(oi) = ParquetOpenInterestStore::open(root) {
            state.oi_store = Some(Arc::new(oi));
        }
        if let Ok(universes) = IndexMembershipProjectionReader::open_with(root, reference, true) {
            state.universes = Arc::new(universes);
        }
        Ok(state)
    }

    /// Whether `root` holds a non-empty `tantra-data` legacy bar catalog ([`AppState::from_catalog_dir`]).
    ///
    /// Ignores placeholder hidden files such as `.gitkeep`.
    pub fn has_catalog(root: &Path) -> bool {
        let catalog = root.join(tantra_runtime_engine::runtime::catalog::CATALOG_DIR);
        let Ok(entries) = std::fs::read_dir(&catalog) else {
            return false;
        };
        entries.filter_map(Result::ok).any(|entry| {
            entry.path().is_dir() && !entry.file_name().to_string_lossy().starts_with('.')
        })
    }

    /// Whether `root` holds a Lakehouse v3 CAS/views catalog ([`AppState::from_lakehouse_v3`]).
    pub fn has_lakehouse_v3(root: &Path) -> bool {
        ManifestResolver::new(root).has_v3_layout()
    }
}

impl Default for AppState {
    /// An empty catalogue: no instruments and no bars.
    fn default() -> Self {
        Self::from_reader(DatasetReader::from_dataset(Default::default()))
    }
}

/// Bridges the async `tantra-feed` bar port to the sync [`tantra_core::BarReader`] the
/// backtest executor reads through, by blocking on the async call.
///
/// The run workers are plain threads (see `service.rs`), so there is no tokio runtime to
/// borrow; `futures::executor::block_on` drives the in-memory `DatasetReader` read to
/// completion on the calling thread. The reader already returns canonical
/// [`tantra_core::Bar`]s, so they are handed on unchanged.
struct SyncBarReader {
    inner: Arc<dyn tantra_runtime_engine::runtime::market_feed::ports::BarReader>,
}

impl tantra_core::BarReader for SyncBarReader {
    fn read_bars(
        &self,
        req: &tantra_core::BarRequest,
    ) -> tantra_core::PortResult<Vec<tantra_core::Bar>> {
        let feed_req = tantra_runtime_engine::runtime::market_feed::ports::BarRequest::new(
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

/// Bridges the async `tantra-feed` tick port to the sync [`tantra_core::TickReader`] the
/// backtest executor reads through; see [`SyncBarReader`]. Quotes and trades are read
/// separately and merged into one chronological [`tantra_core::Tick`] stream.
struct SyncTickReader {
    inner: Arc<dyn tantra_runtime_engine::runtime::market_feed::ports::TickReader>,
}

impl tantra_core::TickReader for SyncTickReader {
    fn read_ticks(
        &self,
        req: &tantra_core::TickRequest,
    ) -> tantra_core::PortResult<Vec<tantra_core::Tick>> {
        let feed_req = tantra_runtime_engine::runtime::market_feed::ports::TickRequest::new(
            req.instrument.clone(),
            Some(UnixNanos::from_datetime(req.from)),
            Some(UnixNanos::from_datetime(req.to)),
        )
        .map_err(feed_port_error)?;
        let quotes = futures::executor::block_on(self.inner.read_quotes(&feed_req))
            .map_err(feed_port_error)?;
        let trades = futures::executor::block_on(self.inner.read_trades(&feed_req))
            .map_err(feed_port_error)?;
        let mut ticks: Vec<tantra_core::Tick> = Vec::with_capacity(quotes.len() + trades.len());
        ticks.extend(
            quotes
                .iter()
                .map(tantra_market_store::canonical::quote_to_canonical),
        );
        ticks.extend(
            trades
                .iter()
                .map(tantra_market_store::canonical::trade_to_canonical),
        );
        ticks.sort_by_key(tantra_core::Tick::receive_ts);
        Ok(ticks)
    }
}

/// Maps a canonical [`tantra_core::Timeframe`] to the feed's bar specification, the inverse
/// of the executor's `bar_spec` -> `Timeframe` mapping.
fn to_feed_spec(
    timeframe: tantra_core::Timeframe,
) -> tantra_runtime_engine::runtime::market_feed::wire::BarSpecification {
    use tantra_runtime_engine::runtime::market_feed::wire::{BarAggregation, PriceType};
    let (step, aggregation) = match timeframe {
        tantra_core::Timeframe::M1 => (1, BarAggregation::Minute),
        tantra_core::Timeframe::M5 => (5, BarAggregation::Minute),
        tantra_core::Timeframe::M15 => (15, BarAggregation::Minute),
        tantra_core::Timeframe::M30 => (30, BarAggregation::Minute),
        tantra_core::Timeframe::H1 => (1, BarAggregation::Hour),
        tantra_core::Timeframe::H2 => (2, BarAggregation::Hour),
        tantra_core::Timeframe::H4 => (4, BarAggregation::Hour),
        tantra_core::Timeframe::D1 => (1, BarAggregation::Day),
        tantra_core::Timeframe::W1 => (1, BarAggregation::Week),
        tantra_core::Timeframe::Month1 => (1, BarAggregation::Month),
    };
    tantra_runtime_engine::runtime::market_feed::wire::BarSpecification::new(
        step,
        aggregation,
        PriceType::Last,
    )
}

/// Maps the feed's async port error onto the canonical [`tantra_core::PortError`] the sync
/// executor's error mapping understands.
fn feed_port_error(
    e: tantra_runtime_engine::runtime::market_feed::ports::PortError,
) -> tantra_core::PortError {
    match e {
        tantra_runtime_engine::runtime::market_feed::ports::PortError::Unsupported(msg) => {
            tantra_core::PortError::Unsupported(msg)
        }
        tantra_runtime_engine::runtime::market_feed::ports::PortError::Internal(msg) => {
            tantra_core::PortError::CalculationFailed(msg)
        }
        tantra_runtime_engine::runtime::market_feed::ports::PortError::Terminal(msg) => {
            tantra_core::PortError::ConnectionFailed(msg)
        }
    }
}

impl fmt::Debug for AppState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppState").finish_non_exhaustive()
    }
}

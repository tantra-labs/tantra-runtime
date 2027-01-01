//! `/trade-journal/*` routes: trade-performance journal.
//!
//! These wrap the pure [`tantra_ledger::performance`] crate — trade
//! annotations, performance metrics, edge score, daily P&L calendar and
//! account comparison — behind HTTP.
//!
//! Journal accounts are deliberately **not** `/portfolio/accounts` (live
//! OMS/trading accounts): a journal account is an analytics grouping, not a
//! live-execution account. This mirrors the three-way-account finding in
//! `tantra-ui-web`'s plan 0011 (trading account vs brokerage connection vs
//! journal account).

use std::sync::{Arc, Mutex};

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tantra_runtime_api::{ErrorCode, ErrorDetail};
use tantra_runtime_engine::exec::paper_exchange::shared_account_id_for;
use uuid::Uuid;

use crate::AppState;
use crate::caller::Caller;
use crate::market::{ApiQuery, error, failure, success};
use tantra_ledger::performance::calendar::build_calendar;
use tantra_ledger::performance::metrics::{
    MetricsError, MetricsInput, compute_edge_score, compute_metrics,
};
use tantra_ledger::performance::store::StoreError;
use tantra_ledger::performance::{
    model::{
        AccountProvenance, ClosedTrade, JournalAccount, JournalAccountId, JournalNote,
        TradeAnnotation,
    },
    store::{JournalStore, StoreLimits},
};
use tantra_runtime_persistence::{AnnotationPatch, TradeJournalError, TradeJournalRepository};
// ---------------------------------------------------------------------------
// Request / response DTOs
// ---------------------------------------------------------------------------

/// `POST /trade-journal/accounts` request body.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct CreateAccountRequest {
    pub display_name: String,
    pub provenance: String, // "Manual" | "Imported" | "BrokerSynced"
    pub currency: String,   // ISO 4217 code, e.g. "INR"
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starting_balance: Option<String>,
}

/// `GET /trade-journal/overview` query parameters.
#[derive(Debug, Deserialize)]
pub struct OverviewQuery {
    #[serde(default)]
    pub from: Option<NaiveDate>,
    #[serde(default)]
    pub to: Option<NaiveDate>,
    #[serde(default)]
    pub compare: Option<String>, // "previous" | "none"
}

/// `GET /trade-journal/trades` query parameters.
#[derive(Debug, Deserialize)]
pub struct TradesQuery {
    #[serde(default)]
    pub from: Option<NaiveDate>,
    #[serde(default)]
    pub to: Option<NaiveDate>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub cursor: Option<String>, // last trade id of the previous page
}

/// `GET /trade-journal/calendar` query parameters.
#[derive(Debug, Deserialize)]
pub struct CalendarQuery {
    pub month: String, // "YYYY-MM"
}

/// `GET /trade-journal/notes` query parameters.
#[derive(Debug, Deserialize)]
pub struct NotesQuery {
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

/// `POST /trade-journal/notes` request body.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct CreateNoteRequest {
    pub account_id: String,
    pub day: String, // "YYYY-MM-DD"
    pub text: String,
}

/// `GET /trade-journal/compare` query parameters.
#[derive(Debug, Deserialize)]
pub struct CompareQuery {
    #[serde(default, rename = "accountA")]
    pub account_a: Option<String>,
    #[serde(default, rename = "accountB")]
    pub account_b: Option<String>,
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub mode: Option<String>, // "previous"
}

/// `PATCH /trade-journal/trades/:id` request body.
#[derive(Debug, Default, Deserialize, schemars::JsonSchema)]
pub struct PatchTradeRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned_risk: Option<Decimal>,
}

/// Lightweight account summary for the journal (distinct from OMS accounts).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct JournalAccountDto {
    pub id: String,
    pub display_name: String,
    pub provenance: String,
    pub currency: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub starting_balance: Option<String>,
}

/// `GET /trade-journal/accounts` response (tantra-runtime gap 0079, plan 0020).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct JournalAccountsResponse {
    pub accounts: Vec<JournalAccountDto>,
}

/// `POST /trade-journal/accounts` response: the created account. Unlike [`JournalAccountDto`]
/// an absent `starting_balance` is an explicit `null` (tantra-runtime gap 0079, plan 0020).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct JournalAccountCreatedDto {
    pub id: String,
    pub display_name: String,
    pub provenance: String,
    pub currency: String,
    pub starting_balance: Option<String>,
}

/// `POST /trade-journal/notes` response (tantra-runtime gap 0079, plan 0020).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct JournalNoteSavedResponse {
    pub ok: bool,
}

/// One closed trade with its annotation (the `/trade-journal/trades` row).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct ClosedTradeDto {
    pub trade_id: String,
    pub instrument: String,
    pub side: String,
    pub quantity: String,
    pub entry_price: String,
    pub exit_price: String,
    pub net_pnl: String,
    pub fees: String,
    pub holding_period_days: i64,
    pub is_long_term: bool,
    pub exit_date: String,
    pub duration_ms: Option<u64>,
    pub annotation: TradeAnnotationDto,
}

/// Trade annotation.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct TradeAnnotationDto {
    pub tags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rating: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub planned_risk: Option<MoneyDto>,
}

/// Money: exact Decimal amount serialized as a string.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct MoneyDto {
    pub amount: String,
    pub currency: String,
}

/// `GET /trade-journal/overview` response (vela `/api/journal/overview` shape).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct OverviewResponse {
    pub as_of: String,
    pub time_zone: String,
    pub range: RangeDto,
    pub metrics: PerformanceMetricsDto,
    pub edge_score: EdgeScoreDto,
    pub days: String,
    pub equity: String,
    pub open_positions: String,
    pub previous: String,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct RangeDto {
    pub from: Option<String>,
    pub to: Option<String>,
}

/// Performance metrics (vela field names, exact-Decimal amounts as strings).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct PerformanceMetricsDto {
    pub total_trades: u64,
    pub closed_trades: u64,
    pub open_trades: u64,
    pub wins: u64,
    pub losses: u64,
    pub breakevens: u64,
    pub net_pnl: String,
    pub gross_pnl: String,
    pub fees: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub win_rate: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub day_win_rate: Option<String>,
    pub trading_days: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profit_factor: Option<String>,
    pub profit_factor_is_infinite: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_win: Option<MoneyDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_loss: Option<MoneyDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_win_loss_ratio: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expectancy: Option<MoneyDto>,
    pub largest_win: String,
    pub largest_loss: String,
    pub max_win_streak: u64,
    pub max_loss_streak: u64,
    pub current_streak: i64,
    pub total_volume: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_duration_ms: Option<u64>,
    pub max_drawdown: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_drawdown_pct: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery_factor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profit_concentration: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_realized_r: Option<String>,
    pub trades_with_risk: u64,
}

/// Edge score composite (0-100).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct EdgeScoreDto {
    pub version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score: Option<String>,
    pub components: EdgeScoreComponentsDto,
    pub closed_trades: u64,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct EdgeScoreComponentsDto {
    pub win_rate: String,
    pub profit_factor: String,
    pub avg_win_loss: String,
    pub drawdown: String,
    pub recovery: String,
    pub consistency: String,
}

/// `GET /trade-journal/trades` response (cursor-paginated).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct TradesListResponse {
    pub trades: Vec<ClosedTradeDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// `GET /trade-journal/calendar` response (vela `/api/journal/calendar` shape).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct CalendarResponse {
    pub calendar: CalendarDto,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct CalendarDto {
    pub year: i32,
    pub month: u32,
    pub weeks: Vec<WeekDto>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct WeekDto {
    pub days: Vec<DayDto>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct DayDto {
    pub date: String,
    pub net_pnl: String,
    pub gross_pnl: String,
    pub fees: String,
    pub trades: u64,
    pub wins: u64,
    pub losses: u64,
    pub breakevens: u64,
    pub volume: String,
}

/// `GET /trade-journal/notes` response.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct NotesListResponse {
    pub notes: Vec<NoteDto>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct NoteDto {
    pub account_id: String,
    pub day: String,
    pub text: String,
}

/// `GET /trade-journal/compare` response.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct CompareResponse {
    pub account_a: AccountComparisonSideDto,
    pub account_b: AccountComparisonSideDto,
    pub is_prior_period: bool,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct AccountComparisonSideDto {
    pub account_id: String,
    pub metrics: PerformanceMetricsDto,
    pub edge_score: EdgeScoreDto,
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Maximum number of per-caller journal partitions held in memory.
pub const MAX_JOURNAL_PARTITIONS: usize = 4096;

/// Per-caller caps of the in-memory journal. A new key into a full collection is refused with
/// 409; replacing an existing entry always works. Nothing is evicted. This store serves runs
/// without a database and is lost on restart; the SQL store
/// ([`tantra_runtime_persistence::SqlxTradeJournalStore`]) is the durable one
/// (gap 0058(d), `docs/gaps/0058-ledger-and-core-consumer-migration.md`).
pub const JOURNAL_LIMITS: StoreLimits = StoreLimits {
    max_accounts: Some(256),
    max_annotations: Some(10_000),
    max_notes: Some(10_000),
    max_closed_trades: Some(100_000),
};

/// Per-caller in-memory trade-journal partitions (gap 0013): each authenticated caller gets
/// its own [`JournalStore`], created lazily. Locks are never held across an await.
#[derive(Debug, Default)]
pub struct CallerJournals {
    inner: std::sync::RwLock<std::collections::HashMap<String, Arc<Mutex<JournalStore>>>>,
}

fn lock_store(store: &Mutex<JournalStore>) -> std::sync::MutexGuard<'_, JournalStore> {
    store
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn from_store_error(err: StoreError) -> TradeJournalError {
    match err {
        StoreError::AccountAlreadyExists(id) => {
            TradeJournalError::AccountAlreadyExists(id.to_string())
        }
        StoreError::AccountNotFound(id) => TradeJournalError::AccountNotFound(id.to_string()),
        StoreError::AnnotationNotFound(id) => TradeJournalError::TradeNotFound(id),
        StoreError::CapacityExceeded { collection, limit } => {
            TradeJournalError::CapacityExceeded { collection, limit }
        }
    }
}

impl CallerJournals {
    /// Seeds `store` as the partition of `owner`.
    pub fn seeded(owner: &str, store: JournalStore) -> Self {
        let mut map = std::collections::HashMap::new();
        map.insert(owner.to_string(), Arc::new(Mutex::new(store)));
        Self {
            inner: std::sync::RwLock::new(map),
        }
    }

    /// The caller's partition, created empty on first use.
    pub fn for_caller(&self, caller: &str) -> Result<Arc<Mutex<JournalStore>>, TradeJournalError> {
        {
            let map = self
                .inner
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(store) = map.get(caller) {
                return Ok(Arc::clone(store));
            }
        }
        let mut map = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(store) = map.get(caller) {
            return Ok(Arc::clone(store));
        }
        if map.len() >= MAX_JOURNAL_PARTITIONS {
            return Err(TradeJournalError::CapacityExceeded {
                collection: "journal_partitions",
                limit: MAX_JOURNAL_PARTITIONS,
            });
        }
        let store = Arc::new(Mutex::new(JournalStore::with_limits(JOURNAL_LIMITS)));
        map.insert(caller.to_string(), Arc::clone(&store));
        Ok(store)
    }
}

#[async_trait::async_trait]
impl TradeJournalRepository for CallerJournals {
    async fn accounts(&self, owner: &str) -> Result<Vec<JournalAccount>, TradeJournalError> {
        let store = self.for_caller(owner)?;
        let store = lock_store(&store);
        let mut accounts: Vec<JournalAccount> = store.accounts().into_iter().cloned().collect();
        accounts.sort_by_key(|a| a.id.to_string());
        Ok(accounts)
    }

    async fn create_account(
        &self,
        owner: &str,
        account: &JournalAccount,
    ) -> Result<(), TradeJournalError> {
        let store = self.for_caller(owner)?;
        let mut store = lock_store(&store);
        let id = account.id.clone();
        let name = account.display_name.clone();
        let result = match &account.starting_balance {
            None => store.create_account(id, name, account.provenance, account.currency),
            Some(balance) => store.create_account_with_balance(
                id,
                name,
                account.provenance,
                account.currency,
                *balance,
            ),
        };
        result.map(|_| ()).map_err(from_store_error)
    }

    async fn closed_trades(
        &self,
        owner: &str,
        from: Option<NaiveDate>,
        to: Option<NaiveDate>,
    ) -> Result<Vec<ClosedTrade>, TradeJournalError> {
        let store = self.for_caller(owner)?;
        let store = lock_store(&store);
        Ok(store
            .closed_trades_in_range(from, to)
            .into_iter()
            .cloned()
            .collect())
    }

    async fn record_closed_trade(
        &self,
        owner: &str,
        trade: &ClosedTrade,
    ) -> Result<bool, TradeJournalError> {
        let store = self.for_caller(owner)?;
        let mut store = lock_store(&store);
        if store.closed_trade(&trade.trade_id).is_some() {
            return Ok(false);
        }
        store
            .try_set_closed_trade(trade.clone())
            .map_err(from_store_error)?;
        Ok(true)
    }

    async fn annotate(
        &self,
        owner: &str,
        trade_id: &str,
        patch: AnnotationPatch,
    ) -> Result<TradeAnnotation, TradeJournalError> {
        let store = self.for_caller(owner)?;
        let mut store = lock_store(&store);
        let mut trade = store
            .closed_trade(trade_id)
            .cloned()
            .ok_or_else(|| TradeJournalError::TradeNotFound(trade_id.to_string()))?;
        trade.annotation = patch.apply(&trade);
        let annotation = trade.annotation.clone();
        store
            .try_set_closed_trade(trade)
            .map_err(from_store_error)?;
        Ok(annotation)
    }

    async fn notes(
        &self,
        owner: &str,
        account: &JournalAccountId,
    ) -> Result<Vec<JournalNote>, TradeJournalError> {
        let store = self.for_caller(owner)?;
        let store = lock_store(&store);
        Ok(store.notes_for_account(account))
    }

    async fn set_note(&self, owner: &str, note: &JournalNote) -> Result<(), TradeJournalError> {
        let store = self.for_caller(owner)?;
        let mut store = lock_store(&store);
        store
            .set_note(&note.account_id, note.day, note.text.clone())
            .map_err(from_store_error)
    }
}

/// The configured journal repository, or the 503 for a server with none.
#[allow(clippy::result_large_err)]
fn journal_repo(state: &AppState) -> Result<&Arc<dyn TradeJournalRepository>, Response> {
    state.journal.as_ref().ok_or_else(|| {
        error(
            ErrorDetail::new(
                ErrorCode::ServiceUnavailable,
                "no trade-performance journal store is configured",
            )
            .with_context(serde_json::json!({"reason": "no_journal_store"})),
        )
    })
}

/// Maps a journal repository failure to its response; internal detail stays in the log.
fn journal_failure(err: TradeJournalError) -> Response {
    let detail = match &err {
        TradeJournalError::AccountAlreadyExists(_) => {
            ErrorDetail::new(ErrorCode::Conflict, err.to_string())
        }
        TradeJournalError::AccountNotFound(_) | TradeJournalError::TradeNotFound(_) => {
            ErrorDetail::new(ErrorCode::NotFound, err.to_string())
        }
        TradeJournalError::CapacityExceeded {
            collection: "journal_partitions",
            ..
        } => ErrorDetail::new(
            ErrorCode::ServiceUnavailable,
            "too many trade-journal partitions",
        )
        .with_context(serde_json::json!({"reason": "journal_partitions_exhausted"})),
        TradeJournalError::CapacityExceeded { collection, limit } => {
            let message = if *collection == "closed_trades" {
                format!(
                    "too many closed trades in the requested range (limit {limit}); narrow the date range"
                )
            } else {
                err.to_string()
            };
            ErrorDetail::new(ErrorCode::Conflict, message).with_context(serde_json::json!({
                "reason": "journal_capacity_exceeded",
                "collection": collection,
                "limit": limit,
            }))
        }
        TradeJournalError::Database(_)
        | TradeJournalError::Json(_)
        | TradeJournalError::Corrupt(_) => {
            tracing::error!(error = %err, "trade journal store failure");
            return failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorDetail::new(ErrorCode::InternalError, "trade journal store failure"),
            );
        }
    };
    error(detail)
}

fn money_dto(money: &tantra_ledger::performance::Money) -> MoneyDto {
    MoneyDto {
        amount: money.amount().to_string(),
        currency: money.currency().code().to_string(),
    }
}

fn optional_money_dto(money: &Option<tantra_ledger::performance::Money>) -> Option<MoneyDto> {
    money.as_ref().map(money_dto)
}

fn trade_dto(trade: &ClosedTrade) -> ClosedTradeDto {
    ClosedTradeDto {
        trade_id: trade.trade_id.clone(),
        instrument: trade.instrument.to_string(),
        side: format!("{:?}", trade.side),
        quantity: trade.quantity.value().to_string(),
        entry_price: trade.entry_price.value().to_string(),
        exit_price: trade.exit_price.value().to_string(),
        net_pnl: trade.net_pnl().amount().to_string(),
        fees: trade.fees.amount().to_string(),
        holding_period_days: trade.holding_period_days,
        is_long_term: trade.is_long_term,
        exit_date: trade.exit_date.to_string(),
        duration_ms: trade.duration_ms,
        annotation: TradeAnnotationDto {
            tags: trade.annotation.tags.clone(),
            rating: trade.annotation.rating,
            review: trade.annotation.review.clone(),
            planned_risk: optional_money_dto(&trade.annotation.planned_risk),
        },
    }
}

#[allow(clippy::result_large_err)]
fn parse_provenance(s: &str) -> Result<AccountProvenance, Response> {
    match s {
        "Manual" => Ok(AccountProvenance::Manual),
        "Imported" => Ok(AccountProvenance::Imported),
        "BrokerSynced" => Ok(AccountProvenance::BrokerSynced),
        _ => Err(failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("invalid provenance {s:?}; must be Manual, Imported or BrokerSynced"),
            ),
        )),
    }
}

fn metrics_dto(
    m: &tantra_ledger::performance::metrics::PerformanceMetrics,
) -> PerformanceMetricsDto {
    PerformanceMetricsDto {
        total_trades: m.total_trades,
        closed_trades: m.closed_trades,
        open_trades: m.open_trades,
        wins: m.wins,
        losses: m.losses,
        breakevens: m.breakevens,
        net_pnl: m.net_pnl.amount().to_string(),
        gross_pnl: m.gross_pnl.amount().to_string(),
        fees: m.fees.amount().to_string(),
        win_rate: m.win_rate.map(|d| d.to_string()),
        day_win_rate: m.day_win_rate.map(|d| d.to_string()),
        trading_days: m.trading_days,
        profit_factor: m.profit_factor.map(|d| d.to_string()),
        profit_factor_is_infinite: m.profit_factor_is_infinite,
        avg_win: m.avg_win.as_ref().map(money_dto),
        avg_loss: m.avg_loss.as_ref().map(money_dto),
        avg_win_loss_ratio: m.avg_win_loss_ratio.map(|d| d.to_string()),
        expectancy: m.expectancy.as_ref().map(money_dto),
        largest_win: m.largest_win.amount().to_string(),
        largest_loss: m.largest_loss.amount().to_string(),
        max_win_streak: m.max_win_streak,
        max_loss_streak: m.max_loss_streak,
        current_streak: m.current_streak,
        total_volume: m.total_volume.amount().to_string(),
        avg_duration_ms: m.avg_duration_ms,
        max_drawdown: m.max_drawdown.amount().to_string(),
        max_drawdown_pct: m.max_drawdown_pct.map(|d| d.to_string()),
        recovery_factor: m.recovery_factor.map(|d| d.to_string()),
        profit_concentration: m.profit_concentration.map(|d| d.to_string()),
        avg_realized_r: m.avg_realized_r.map(|d| d.to_string()),
        trades_with_risk: m.trades_with_risk,
    }
}

fn edge_score_dto(e: &tantra_ledger::performance::metrics::EdgeScore) -> EdgeScoreDto {
    EdgeScoreDto {
        version: e.version,
        score: e.score.map(|d| d.to_string()),
        components: EdgeScoreComponentsDto {
            win_rate: e.components.win_rate.to_string(),
            profit_factor: e.components.profit_factor.to_string(),
            avg_win_loss: e.components.avg_win_loss.to_string(),
            drawdown: e.components.drawdown.to_string(),
            recovery: e.components.recovery.to_string(),
            consistency: e.components.consistency.to_string(),
        },
        closed_trades: e.closed_trades,
    }
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/// A 201 response carrying `data` in the standard envelope.
fn created<T: Serialize>(data: T) -> Response {
    let mut response = success(data);
    *response.status_mut() = StatusCode::CREATED;
    response
}

fn invalid(message: impl Into<String>) -> Response {
    failure(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorDetail::new(ErrorCode::ValidationInvalidRequest, message),
    )
}

fn annotation_dto(annotation: &TradeAnnotation) -> TradeAnnotationDto {
    TradeAnnotationDto {
        tags: annotation.tags.clone(),
        rating: annotation.rating,
        review: annotation.review.clone(),
        planned_risk: optional_money_dto(&annotation.planned_risk),
    }
}

/// `GET /trade-journal/accounts` — list journal accounts.
///
/// Distinct from `/portfolio/accounts` (live OMS/trading accounts): a journal
/// account is an analytics grouping, not a live-execution account.
pub async fn get_trade_journal_accounts(
    caller: Caller,
    State(state): State<Arc<AppState>>,
) -> Response {
    let repo = match journal_repo(&state) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let accounts: Vec<JournalAccountDto> = match repo.accounts(&caller.0).await {
        Ok(accounts) => accounts
            .iter()
            .map(|a| JournalAccountDto {
                id: a.id.to_string(),
                display_name: a.display_name.clone(),
                provenance: format!("{:?}", a.provenance),
                currency: a.currency.code().to_string(),
                starting_balance: a.starting_balance.as_ref().map(|m| m.amount().to_string()),
            })
            .collect(),
        Err(e) => return journal_failure(e),
    };
    success(JournalAccountsResponse { accounts })
}

/// `POST /trade-journal/accounts` — create a journal account.
pub async fn post_trade_journal_account(
    caller: Caller,
    State(state): State<Arc<AppState>>,
    axum::extract::Json(request): axum::extract::Json<CreateAccountRequest>,
) -> Response {
    let repo = match journal_repo(&state) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let provenance = match parse_provenance(&request.provenance) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let currency = match tantra_core::Currency::from_code(&request.currency) {
        Ok(c) => c,
        Err(_) => return invalid(format!("invalid currency {:?}", request.currency)),
    };
    let starting_balance = match request.starting_balance.as_deref() {
        None => None,
        Some(s) => match s.parse::<Decimal>() {
            Ok(amount) => Some(tantra_ledger::performance::Money::new(amount, currency)),
            Err(_) => return invalid("invalid starting_balance"),
        },
    };
    let mut account = JournalAccount::new(
        JournalAccountId::new(format!("jn-{}", Uuid::new_v4())),
        request.display_name,
        provenance,
        currency,
    );
    account.starting_balance = starting_balance;
    if let Err(e) = repo.create_account(&caller.0, &account).await {
        return journal_failure(e);
    }
    created(JournalAccountCreatedDto {
        id: account.id.0,
        display_name: account.display_name,
        provenance: format!("{:?}", account.provenance),
        currency: account.currency.code().to_string(),
        starting_balance: account.starting_balance.map(|m| m.amount().to_string()),
    })
}

/// `GET /trade-journal/overview` — metrics + edge score.
pub async fn get_trade_journal_overview(
    caller: Caller,
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<OverviewQuery>,
) -> Response {
    let repo = match journal_repo(&state) {
        Ok(r) => r,
        Err(r) => return r,
    };
    // The HTTP layer is allowed the wall clock; the metrics engine itself is
    // domain-pure (tantra-ledger plan 0004 — `MetricsInput::new` takes the
    // as-of explicitly and never queries the clock).
    let now = state.clock.now();
    let trades = match repo.closed_trades(&caller.0, query.from, query.to).await {
        Ok(t) => t,
        Err(e) => return journal_failure(e),
    };
    let input = MetricsInput::new(trades, now);
    let metrics = match metrics_or_default(&input) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    let edge_score = compute_edge_score(&metrics);

    let range_dto = RangeDto {
        from: query.from.map(|d| d.to_string()),
        to: query.to.map(|d| d.to_string()),
    };
    let previous = if query.compare.as_deref() == Some("previous") {
        // Compare against the prior period of equal length: split the traded
        // range at its midpoint and score the earlier half.
        let (from, to) = match (query.from, query.to) {
            (Some(f), Some(t)) => {
                let days = t.signed_duration_since(f).num_days();
                let mid = f + chrono::Duration::days(days / 2);
                (Some(f), Some(mid))
            }
            _ => (None, None),
        };
        let prior_trades = match repo.closed_trades(&caller.0, from, to).await {
            Ok(t) => t,
            Err(e) => return journal_failure(e),
        };
        let prior = match metrics_or_default(&MetricsInput::new(prior_trades, now)) {
            Ok(m) => m,
            Err(r) => return *r,
        };
        Some(format!("{:?}", compute_edge_score(&prior).score))
    } else {
        None
    };

    let response = OverviewResponse {
        as_of: now.to_rfc3339(),
        time_zone: "UTC".to_string(),
        range: range_dto,
        metrics: metrics_dto(&metrics),
        edge_score: edge_score_dto(&edge_score),
        days: metrics.trading_days.to_string(),
        equity: metrics.net_pnl.amount().to_string(),
        open_positions: metrics.open_trades.to_string(),
        previous: previous.unwrap_or_default(),
    };
    success(response)
}

/// `GET /trade-journal/trades` — closed trades with annotations, cursor-paginated.
///
/// Rows are ordered by (exit date, trade id); the cursor is the last trade id of the previous
/// page and is located in that ordered list.
pub async fn get_trade_journal_trades(
    caller: Caller,
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<TradesQuery>,
) -> Response {
    let repo = match journal_repo(&state) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let trades = match repo.closed_trades(&caller.0, query.from, query.to).await {
        Ok(t) => t,
        Err(e) => return journal_failure(e),
    };
    let start = match &query.cursor {
        None => 0,
        Some(cursor) => match trades.iter().position(|t| &t.trade_id == cursor) {
            Some(index) => index + 1,
            None => return invalid("unknown cursor"),
        },
    };
    let limit = query.limit.unwrap_or(100).max(1);
    let remaining = trades.get(start..).unwrap_or_default();
    let page: Vec<&ClosedTrade> = remaining.iter().take(limit).collect();
    let next_cursor = if remaining.len() > page.len() {
        page.last().map(|t| t.trade_id.clone())
    } else {
        None
    };
    success(TradesListResponse {
        trades: page.into_iter().map(trade_dto).collect(),
        next_cursor,
    })
}

/// `PATCH /trade-journal/trades/:id` — set a trade's annotation.
pub async fn patch_trade_journal_trade(
    caller: Caller,
    State(state): State<Arc<AppState>>,
    Path(trade_id): Path<String>,
    axum::extract::Json(request): axum::extract::Json<PatchTradeRequest>,
) -> Response {
    let repo = match journal_repo(&state) {
        Ok(r) => r,
        Err(r) => return r,
    };
    if let Some(rating) = request.rating
        && !(1..=5).contains(&rating)
    {
        return invalid(format!("rating {rating} out of range 1..=5"));
    }
    let patch = AnnotationPatch {
        tags: request.tags,
        rating: request.rating,
        review: request.review,
        planned_risk: request.planned_risk,
    };
    match repo.annotate(&caller.0, &trade_id, patch).await {
        Ok(annotation) => success(annotation_dto(&annotation)),
        Err(e) => journal_failure(e),
    }
}

/// `GET /trade-journal/calendar` — daily P&L heatmap for a month.
pub async fn get_trade_journal_calendar(
    caller: Caller,
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<CalendarQuery>,
) -> Response {
    let repo = match journal_repo(&state) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let (year, month) = match parse_month(&query.month) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let Some(first) = NaiveDate::from_ymd_opt(year, month, 1) else {
        return invalid(format!("invalid month {:?}", query.month));
    };
    let next_first = if month == 12 {
        NaiveDate::from_ymd_opt(year.saturating_add(1), 1, 1)
    } else {
        NaiveDate::from_ymd_opt(year, month + 1, 1)
    };
    let Some(last) = next_first.and_then(|d| d.pred_opt()) else {
        return invalid(format!("invalid month {:?}", query.month));
    };
    let trades = match repo.closed_trades(&caller.0, Some(first), Some(last)).await {
        Ok(t) => t,
        Err(e) => return journal_failure(e),
    };
    let calendar = match build_calendar(&trades, year, month) {
        Ok(c) => c,
        Err(e) => return invalid(e.to_string()),
    };
    success(CalendarResponse {
        calendar: CalendarDto {
            year: calendar.year,
            month: calendar.month,
            weeks: calendar
                .weeks
                .into_iter()
                .map(|w| WeekDto {
                    days: w
                        .days
                        .into_iter()
                        .map(|d| DayDto {
                            date: d.date.to_string(),
                            net_pnl: d.net_pnl.amount().to_string(),
                            gross_pnl: d.gross_pnl.amount().to_string(),
                            fees: d.fees.amount().to_string(),
                            trades: d.trades,
                            wins: d.wins,
                            losses: d.losses,
                            breakevens: d.breakevens,
                            volume: d.volume.amount().to_string(),
                        })
                        .collect(),
                })
                .collect(),
        },
    })
}

/// `GET /trade-journal/notes` — day-keyed journal notes for an account.
pub async fn get_trade_journal_notes(
    caller: Caller,
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<NotesQuery>,
) -> Response {
    let repo = match journal_repo(&state) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let account_id = match query.account {
        Some(a) => JournalAccountId::new(a),
        None => return invalid("account query parameter is required"),
    };
    let notes = match repo.notes(&caller.0, &account_id).await {
        Ok(n) => n,
        Err(e) => return journal_failure(e),
    };
    let limit = query.limit.unwrap_or(usize::MAX);
    let dtos: Vec<NoteDto> = notes
        .into_iter()
        .take(limit)
        .map(|n| NoteDto {
            account_id: n.account_id.to_string(),
            day: n.day.to_string(),
            text: n.text,
        })
        .collect();
    success(NotesListResponse { notes: dtos })
}

/// `POST /trade-journal/notes` — create or replace a day-keyed note.
pub async fn post_trade_journal_note(
    caller: Caller,
    State(state): State<Arc<AppState>>,
    axum::extract::Json(request): axum::extract::Json<CreateNoteRequest>,
) -> Response {
    let repo = match journal_repo(&state) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let account_id = JournalAccountId::new(request.account_id);
    let day = match NaiveDate::parse_from_str(&request.day, "%Y-%m-%d") {
        Ok(d) => d,
        Err(_) => {
            return invalid(format!(
                "invalid day {:?}; expected YYYY-MM-DD",
                request.day
            ));
        }
    };
    let note = JournalNote::new(account_id, day, request.text);
    if let Err(e) = repo.set_note(&caller.0, &note).await {
        return journal_failure(e);
    }
    created(JournalNoteSavedResponse { ok: true })
}

/// Journal account a trade belongs to: the one it was booked to, or the owner's paper account for
/// a trade stored before accounts were recorded (runtime gap 0058).
fn effective_account(trade: &ClosedTrade, owner: &str) -> String {
    trade.account_id.as_ref().map_or_else(
        || shared_account_id_for(owner).0,
        |account| account.as_str().to_owned(),
    )
}

/// `GET /trade-journal/compare` — two-sided metrics comparison.
pub async fn get_trade_journal_compare(
    caller: Caller,
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<CompareQuery>,
) -> Response {
    let repo = match journal_repo(&state) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let now = state.clock.now();

    let (trades_a, trades_b, is_prior_period, id_a, id_b) =
        if let (Some(a), Some(b)) = (&query.account_a, &query.account_b) {
            let all = match repo.closed_trades(&caller.0, None, None).await {
                Ok(t) => t,
                Err(e) => return journal_failure(e),
            };
            let on = |id: &str| -> Vec<ClosedTrade> {
                all.iter()
                    .filter(|t| effective_account(t, &caller.0) == id)
                    .cloned()
                    .collect()
            };
            (on(a), on(b), false, a.clone(), b.clone())
        } else if let Some(account) = &query.account {
            if query.mode.as_deref() != Some("previous") {
                return invalid("compare with a single account requires mode=previous");
            }
            let mut all_trades = match repo.closed_trades(&caller.0, None, None).await {
                Ok(t) => t,
                Err(e) => return journal_failure(e),
            };
            all_trades.sort_by_key(|t| t.exit_date);
            let mid = all_trades.len() / 2;
            let prior: Vec<ClosedTrade> = all_trades.iter().take(mid).cloned().collect();
            let current: Vec<ClosedTrade> = all_trades.iter().skip(mid).cloned().collect();
            (
                current,
                prior,
                true,
                account.clone(),
                format!("{account} (prior)"),
            )
        } else {
            return invalid("provide accountA+accountB or account+mode=previous");
        };

    let metrics_a = match metrics_or_default(&MetricsInput::new(trades_a, now)) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    let edge_a = compute_edge_score(&metrics_a);
    let metrics_b = match metrics_or_default(&MetricsInput::new(trades_b, now)) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    let edge_b = compute_edge_score(&metrics_b);

    success(CompareResponse {
        account_a: AccountComparisonSideDto {
            account_id: id_a,
            metrics: metrics_dto(&metrics_a),
            edge_score: edge_score_dto(&edge_a),
        },
        account_b: AccountComparisonSideDto {
            account_id: id_b,
            metrics: metrics_dto(&metrics_b),
            edge_score: edge_score_dto(&edge_b),
        },
        is_prior_period,
    })
}

#[allow(clippy::result_large_err)]
fn parse_month(s: &str) -> Result<(i32, u32), Response> {
    let parts: Vec<&str> = s.split('-').collect();
    if parts.len() != 2 {
        return Err(failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("invalid month {s:?}; expected YYYY-MM"),
            ),
        ));
    }
    let year: i32 = parts[0].parse().map_err(|_| {
        failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("invalid year {:?}", parts[0]),
            ),
        )
    })?;
    let month: u32 = parts[1].parse().map_err(|_| {
        failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("invalid month {:?}", parts[1]),
            ),
        )
    })?;
    if !(1..=12).contains(&month) {
        return Err(failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("month {month} out of range 1..=12"),
            ),
        ));
    }
    Ok((year, month))
}

/// Compute metrics, defaulting for empty/unsorted input but rejecting mixed
/// currencies with a 422 rather than silently reporting zeros.
fn metrics_or_default(
    input: &MetricsInput,
) -> Result<tantra_ledger::performance::metrics::PerformanceMetrics, Box<Response>> {
    match compute_metrics(input) {
        Ok(m) => Ok(m),
        Err(e @ MetricsError::CurrencyMismatch { .. }) => Err(Box::new(failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(ErrorCode::ValidationInvalidRequest, e.to_string()),
        ))),
        Err(_) => Ok(default_metrics()),
    }
}

fn default_metrics() -> tantra_ledger::performance::metrics::PerformanceMetrics {
    tantra_ledger::performance::metrics::PerformanceMetrics {
        total_trades: 0,
        closed_trades: 0,
        open_trades: 0,
        wins: 0,
        losses: 0,
        breakevens: 0,
        net_pnl: tantra_ledger::performance::Money::zero_inr(),
        gross_pnl: tantra_ledger::performance::Money::zero_inr(),
        fees: tantra_ledger::performance::Money::zero_inr(),
        win_rate: None,
        day_win_rate: None,
        trading_days: 0,
        profit_factor: None,
        profit_factor_is_infinite: false,
        avg_win: None,
        avg_loss: None,
        avg_win_loss_ratio: None,
        expectancy: None,
        largest_win: tantra_ledger::performance::Money::zero_inr(),
        largest_loss: tantra_ledger::performance::Money::zero_inr(),
        max_win_streak: 0,
        max_loss_streak: 0,
        current_streak: 0,
        total_volume: tantra_ledger::performance::Money::zero_inr(),
        avg_duration_ms: None,
        max_drawdown: tantra_ledger::performance::Money::zero_inr(),
        max_drawdown_pct: None,
        recovery_factor: None,
        profit_concentration: None,
        avg_realized_r: None,
        trades_with_risk: 0,
    }
}

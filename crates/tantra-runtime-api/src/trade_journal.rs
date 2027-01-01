//! `/trade-journal/*` wire DTOs: request bodies and response read models of the trade-performance
//! journal (tantra-runtime gap 0079, plan 0020).

#![allow(missing_docs)]

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// `POST /trade-journal/accounts` request body.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct CreateAccountRequest {
    pub display_name: String,
    pub provenance: String, // "Manual" | "Imported" | "BrokerSynced"
    pub currency: String,   // ISO 4217 code, e.g. "INR"
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starting_balance: Option<String>,
}

/// `POST /trade-journal/notes` request body.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct CreateNoteRequest {
    pub account_id: String,
    pub day: String, // "YYYY-MM-DD"
    pub text: String,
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

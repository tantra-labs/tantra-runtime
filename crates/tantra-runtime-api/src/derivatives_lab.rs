//! Pure wire DTOs and query resolution for the Derivatives Labs endpoints
//! `GET /api/v2/options/oi-timeseries` and `GET /api/v2/futures/buildup-cycle` (gap 0046).
//!
//! Zero I/O, zero wall-clock access, zero floating point: every OI, price, premium and
//! percentage serializes as an exact decimal string (`Decimal`).

use chrono::NaiveDate;
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::market::invalid;
use crate::options_chain::resolve_underlying_symbol;
use crate::wire::ErrorDetail;

/// Default number of intraday points returned by `/options/oi-timeseries`.
pub const DEFAULT_OI_TIMESERIES_POINTS: usize = 500;
/// Hard cap on intraday points returned by `/options/oi-timeseries`.
pub const MAX_OI_TIMESERIES_POINTS: usize = 2_000;
/// Default number of sessions scanned by `/futures/buildup-cycle`.
pub const DEFAULT_FUTURES_SESSIONS: usize = 50;
/// Hard cap on sessions returned by `/futures/buildup-cycle`.
pub const MAX_FUTURES_SESSIONS: usize = 250;

/// `GET /api/v2/options/oi-timeseries` query parameters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OptionsOiTimeseriesQuery {
    /// Underlying symbol or instrument id (e.g. `NIFTY`, `NSE:NIFTY50-INDEX`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    /// Option expiry (`YYYY-MM-DD`); expired expiries replay historical sessions. Defaults to
    /// the nearest listed expiry on or after `as_of` (else the latest listed one).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiry: Option<String>,
    /// Session date (`YYYY-MM-DD`, UTC day) to replay. Omitted: every retained snapshot.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    /// Maximum number of most-recent points to return (default 500, capped at 2000).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<String>,
}

/// Validated [`OptionsOiTimeseriesQuery`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedOptionsOiTimeseriesQuery {
    /// F&O underlying root (e.g. `NIFTY`).
    pub underlying: String,
    /// Requested expiry, if any.
    pub expiry: Option<NaiveDate>,
    /// Requested session date, if any.
    pub as_of: Option<NaiveDate>,
    /// Point cap (`1..=MAX_OI_TIMESERIES_POINTS`).
    pub limit: usize,
}

fn parse_date(field: &str, reason: &str, text: &str) -> Result<NaiveDate, ErrorDetail> {
    NaiveDate::parse_from_str(text.trim(), "%Y-%m-%d").map_err(|_| {
        invalid(
            field,
            reason,
            format!("{field} {text:?} must be formatted as YYYY-MM-DD"),
        )
    })
}

fn parse_count(
    field: &str,
    text: Option<&str>,
    default: usize,
    max: usize,
) -> Result<usize, ErrorDetail> {
    let Some(text) = text.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(default);
    };
    match text.parse::<usize>() {
        Ok(n) if (1..=max).contains(&n) => Ok(n),
        _ => Err(invalid(
            field,
            "out_of_range",
            format!("{field} {text:?} must be an integer in 1..={max}"),
        )),
    }
}

fn required_root(symbol: Option<&str>) -> Result<String, ErrorDetail> {
    let raw = symbol
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            invalid(
                "symbol",
                "missing_symbol",
                "`symbol` query parameter is required",
            )
        })?;
    resolve_underlying_symbol(raw).map(|(_, root)| root)
}

fn optional_date(
    field: &str,
    reason: &str,
    text: Option<&str>,
) -> Result<Option<NaiveDate>, ErrorDetail> {
    text.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|t| parse_date(field, reason, t))
        .transpose()
}

impl OptionsOiTimeseriesQuery {
    /// Validates the query without reading any clock or store.
    pub fn resolve(&self) -> Result<ResolvedOptionsOiTimeseriesQuery, ErrorDetail> {
        Ok(ResolvedOptionsOiTimeseriesQuery {
            underlying: required_root(self.symbol.as_deref())?,
            expiry: optional_date("expiry", "invalid_expiry", self.expiry.as_deref())?,
            as_of: optional_date("as_of", "invalid_as_of", self.as_of.as_deref())?,
            limit: parse_count(
                "limit",
                self.limit.as_deref(),
                DEFAULT_OI_TIMESERIES_POINTS,
                MAX_OI_TIMESERIES_POINTS,
            )?,
        })
    }
}

/// One minute-level point of the OI / PCR / straddle trajectory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OptionsOiPointDto {
    /// RFC 3339 UTC snapshot timestamp.
    pub as_of: String,
    /// Underlying spot at the snapshot, when recorded.
    pub spot: Option<Decimal>,
    /// Total call open interest.
    pub ce_oi: Decimal,
    /// Total put open interest.
    pub pe_oi: Decimal,
    /// Put-call ratio (`0` when `ce_oi == 0`).
    pub pcr: Decimal,
    /// `pe_oi - ce_oi`.
    pub pe_ce_oi_diff: Decimal,
    /// ATM strike (closest to spot, else the central strike).
    pub atm_strike: Option<Decimal>,
    /// ATM call last-traded price.
    pub ce_ltp: Option<Decimal>,
    /// ATM put last-traded price.
    pub pe_ltp: Option<Decimal>,
    /// ATM straddle premium; `null` unless both legs carry an `ltp`.
    pub straddle_premium: Option<Decimal>,
    /// ATM call implied volatility.
    pub ce_iv: Option<Decimal>,
    /// ATM put implied volatility.
    pub pe_iv: Option<Decimal>,
}

/// Side of a Smart OI zone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SmartOiSideDto {
    /// Call-writer wall at or above spot.
    Resistance,
    /// Put-writer wall at or below spot.
    Support,
}

/// A 3-strike institutional OI cluster.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SmartOiZoneDto {
    /// Resistance (`CE`) or support (`PE`).
    pub side: SmartOiSideDto,
    /// Lowest strike of the cluster.
    pub low_strike: Decimal,
    /// Peak-OI strike inside the cluster.
    pub anchor_strike: Decimal,
    /// Highest strike of the cluster.
    pub high_strike: Decimal,
    /// Sum of dominant-leg OI across the cluster.
    pub cluster_oi: Decimal,
    /// Net session OI change across the cluster.
    pub net_oi_change: Decimal,
    /// Share of total same-side chain OI in `[0, 1]`.
    pub dominance_ratio: Decimal,
}

/// An unwind breakout/breakdown signal off a [`SmartOiZoneDto`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SmartOiBreakoutDto {
    /// `bullish_unwind` (call unwind) or `bearish_unwind` (put unwind).
    pub direction: String,
    /// Strike boundary being breached.
    pub trigger_strike: Decimal,
    /// Fraction of cluster OI unwinding.
    pub unwind_fraction: Decimal,
    /// The associated zone.
    pub zone: SmartOiZoneDto,
}

/// Smart OI clustering of the latest snapshot in the window.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SmartOiDto {
    /// RFC 3339 timestamp of the snapshot the zones were computed from.
    pub as_of: String,
    /// Spot used to split support/resistance.
    pub spot: Decimal,
    /// Support zones, strongest first.
    pub support_zones: Vec<SmartOiZoneDto>,
    /// Resistance zones, strongest first.
    pub resistance_zones: Vec<SmartOiZoneDto>,
    /// Unwind breakouts.
    pub breakouts: Vec<SmartOiBreakoutDto>,
    /// Centre strike of the strongest support cluster.
    pub strongest_support: Option<Decimal>,
    /// Centre strike of the strongest resistance cluster.
    pub strongest_resistance: Option<Decimal>,
}

/// Where the points were read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DerivativesSource {
    /// Durable lakehouse (`derivatives/intraday_chain` or legacy hive layout).
    Lakehouse,
    /// Bounded in-process ring buffer fed by the live quote store.
    LiveBuffer,
}

/// Response of `GET /api/v2/options/oi-timeseries`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OptionsOiTimeseriesResponse {
    /// F&O underlying root.
    pub underlying: String,
    /// Expiry the series belongs to (`YYYY-MM-DD`).
    pub expiry: String,
    /// Every expiry the readers can replay (includes expired ones), ascending.
    pub available_expiries: Vec<String>,
    /// Origin of the points.
    pub source: DerivativesSource,
    /// Chronological points (most recent `limit` when truncated).
    pub points: Vec<OptionsOiPointDto>,
    /// True when older points were dropped to honour `limit`.
    pub truncated: bool,
    /// Smart OI clusters for the latest snapshot; `null` when no spot is recorded.
    pub smart_oi: Option<SmartOiDto>,
}

/// `GET /api/v2/futures/buildup-cycle` query parameters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FuturesBuildupCycleQuery {
    /// Underlying symbol or instrument id (e.g. `NIFTY`, `RELIANCE`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    /// First trading date (`YYYY-MM-DD`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// Last trading date (`YYYY-MM-DD`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    /// Trailing sessions to scan (default 50, capped at 250).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sessions: Option<String>,
}

/// Validated [`FuturesBuildupCycleQuery`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedFuturesBuildupCycleQuery {
    /// F&O underlying root.
    pub underlying: String,
    /// Lower date bound.
    pub from: Option<NaiveDate>,
    /// Upper date bound.
    pub to: Option<NaiveDate>,
    /// Trailing session count (`1..=MAX_FUTURES_SESSIONS`).
    pub sessions: usize,
}

impl FuturesBuildupCycleQuery {
    /// Validates the query without reading any clock or store.
    pub fn resolve(&self) -> Result<ResolvedFuturesBuildupCycleQuery, ErrorDetail> {
        let from = optional_date("from", "invalid_from", self.from.as_deref())?;
        let to = optional_date("to", "invalid_to", self.to.as_deref())?;
        if let (Some(f), Some(t)) = (from, to)
            && f > t
        {
            return Err(invalid(
                "from",
                "from_after_to",
                "`from` must not be after `to`",
            ));
        }
        Ok(ResolvedFuturesBuildupCycleQuery {
            underlying: required_root(self.symbol.as_deref())?,
            from,
            to,
            sessions: parse_count(
                "sessions",
                self.sessions.as_deref(),
                DEFAULT_FUTURES_SESSIONS,
                MAX_FUTURES_SESSIONS,
            )?,
        })
    }
}

/// Four-quadrant buildup phase of one session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BuildupPhaseDto {
    /// Price up, OI up.
    LongBuildup,
    /// Price down, OI up.
    ShortBuildup,
    /// Price up, OI down.
    ShortCovering,
    /// Price down, OI down.
    LongUnwinding,
    /// No price or OI change.
    Neutral,
}

/// Multi-session cycle regime.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FuturesCycleRegimeDto {
    /// `|LB - SB| <= 5`: range-bound premium-selling regime.
    RangeBoundOptionSell,
    /// Sustained bullish accumulation.
    SustainedAccumulation,
    /// Sustained bearish distribution.
    SustainedDistribution,
}

/// One continuous near-month futures session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FuturesSessionDto {
    /// Trading date (`YYYY-MM-DD`).
    pub trade_date: String,
    /// Near-month expiry (`YYYY-MM-DD`).
    pub near_expiry: String,
    /// Underlying spot close.
    pub spot_close: Decimal,
    /// Futures close.
    pub fut_close: Decimal,
    /// Session price change (%).
    pub price_chg_pct: Decimal,
    /// Open interest (contracts).
    pub oi_contracts: Decimal,
    /// Session OI change (contracts).
    pub chg_in_oi: Decimal,
    /// Session OI change (%).
    pub oi_chg_pct: Decimal,
    /// Futures-vs-spot basis (%).
    pub basis_pct: Decimal,
    /// Annualized carry (%).
    pub annualized_carry_pct: Decimal,
    /// Four-quadrant phase classified from the price and OI changes.
    pub phase: BuildupPhaseDto,
}

/// Window summary of the 4-phase cycle scan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FuturesCycleDto {
    /// Sessions scanned.
    pub sessions_evaluated: u32,
    /// Long-buildup session count.
    pub lb_days: u32,
    /// Short-buildup session count.
    pub sb_days: u32,
    /// Short-covering session count.
    pub sc_days: u32,
    /// Long-unwinding session count.
    pub lu_days: u32,
    /// Classified regime.
    pub regime: FuturesCycleRegimeDto,
    /// Mean basis (%).
    pub avg_basis_pct: Decimal,
    /// Mean annualized carry (%).
    pub avg_carry_pct: Decimal,
    /// OI change first-to-last session (%).
    pub net_oi_chg_pct: Decimal,
}

/// Response of `GET /api/v2/futures/buildup-cycle`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FuturesBuildupCycleResponse {
    /// F&O underlying root.
    pub underlying: String,
    /// Chronological sessions with their phase.
    pub sessions: Vec<FuturesSessionDto>,
    /// Cycle summary over `sessions`.
    pub cycle: FuturesCycleDto,
    /// Latest-session basis (%), `null` when no sessions exist.
    pub latest_basis_pct: Option<Decimal>,
    /// Latest-session annualized carry (%), `null` when no sessions exist.
    pub latest_annualized_carry_pct: Option<Decimal>,
}

/// Hard cap on entries returned by `/futures/heatmap`.
pub const MAX_FUTURES_HEATMAP_ENTRIES: usize = 500;

/// `GET /api/v2/futures/heatmap` query parameters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FuturesHeatmapQuery {
    /// Session date (`YYYY-MM-DD`). Defaults to the latest available session per underlying.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    /// Optional case-insensitive sector filter (e.g. `"Financial Services"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sector: Option<String>,
    /// Maximum number of entries to return (1..=500).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// Validated [`FuturesHeatmapQuery`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedFuturesHeatmapQuery {
    /// Optional session date bound.
    pub as_of: Option<NaiveDate>,
    /// Optional sector filter.
    pub sector: Option<String>,
    /// Optional entry cap (`1..=MAX_FUTURES_HEATMAP_ENTRIES`).
    pub limit: Option<usize>,
}

impl FuturesHeatmapQuery {
    /// Validates the query without reading any clock or store.
    pub fn resolve(&self) -> Result<ResolvedFuturesHeatmapQuery, ErrorDetail> {
        let as_of = optional_date("as_of", "invalid_as_of", self.as_of.as_deref())?;
        let sector = self
            .sector
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let limit = match self.limit {
            None => None,
            Some(n) if (1..=MAX_FUTURES_HEATMAP_ENTRIES).contains(&(n as usize)) => {
                Some(n as usize)
            }
            Some(n) => {
                return Err(invalid(
                    "limit",
                    "out_of_range",
                    format!("limit {n} must be an integer in 1..={MAX_FUTURES_HEATMAP_ENTRIES}"),
                ));
            }
        };
        Ok(ResolvedFuturesHeatmapQuery {
            as_of,
            sector,
            limit,
        })
    }
}

/// One underlying's latest futures buildup entry in `GET /api/v2/futures/heatmap`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FuturesHeatmapEntryDto {
    /// F&O underlying root (e.g. `"NIFTY"`, `"RELIANCE"`).
    pub underlying: String,
    /// Sector classification when known.
    pub sector: Option<String>,
    /// Latest trading date evaluated.
    pub trade_date: NaiveDate,
    /// Four-quadrant buildup regime (`long_buildup`, `short_buildup`, `short_covering`, `long_unwinding`, `neutral`).
    pub regime: String,
    /// Futures-vs-spot basis (%).
    pub basis: Option<Decimal>,
    /// Annualized cost-of-carry (%).
    pub annualized_carry_pct: Option<Decimal>,
    /// End-of-session open interest (contracts).
    pub oi: Decimal,
    /// Session-over-session open-interest change (contracts).
    pub oi_change: Decimal,
    /// Session-over-session price change (%).
    pub price_change_pct: Option<Decimal>,
}

/// Per-sector buildup count summary in `GET /api/v2/futures/heatmap`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SectorBuildupSummaryDto {
    /// Sector name (or `"Unclassified"` when unknown).
    pub sector: String,
    /// Total underlyings in this sector.
    pub count: usize,
    /// Underlyings in `long_buildup`.
    pub long_buildup: usize,
    /// Underlyings in `short_buildup`.
    pub short_buildup: usize,
    /// Underlyings in `short_covering`.
    pub short_covering: usize,
    /// Underlyings in `long_unwinding`.
    pub long_unwinding: usize,
}

/// Response of `GET /api/v2/futures/heatmap`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FuturesHeatmapResponse {
    /// Effective session date (`as_of` when given, else latest observed trade date).
    pub as_of: Option<NaiveDate>,
    /// Per-underlying heatmap entries.
    pub entries: Vec<FuturesHeatmapEntryDto>,
    /// Aggregated buildup counts per sector.
    pub sectors: Vec<SectorBuildupSummaryDto>,
}

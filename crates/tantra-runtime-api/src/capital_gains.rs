//! Wire DTOs for `GET /api/v2/portfolios/{id}/capital-gains`: FIFO-realized delivery-equity
//! capital gains of one stored portfolio, per Indian financial year. Exact `Decimal` strings.

use chrono::NaiveDate;
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tantra_core::{Currency, InstrumentId};

/// `GET /portfolios/{id}/capital-gains` query parameters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CapitalGainsQuery {
    /// Financial year label such as `2026-27`; omitted selects the latest year with sales.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fy: Option<String>,
}

/// Realized totals for one financial year.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FinancialYearGainsDto {
    /// Financial year label such as `2026-27`.
    pub year: String,
    /// Net gain on lots held up to a year.
    pub short_term_gain: Decimal,
    /// Net gain on lots held longer than a year.
    pub long_term_gain: Decimal,
    /// Short- plus long-term gain.
    pub total_gain: Decimal,
    /// Sale proceeds net of sell charges.
    pub proceeds: Decimal,
    /// Purchase cost including buy charges.
    pub cost: Decimal,
    /// Buy plus sell charges included in the figures.
    pub charges: Decimal,
    /// Number of realized lots.
    pub lot_count: u32,
}

/// One FIFO-matched buy/sell pair.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RealizedLotDto {
    /// Instrument sold.
    pub instrument: InstrumentId,
    /// Matched quantity.
    pub quantity: Decimal,
    /// Purchase date.
    pub buy_date: NaiveDate,
    /// Sale date.
    pub sell_date: NaiveDate,
    /// Purchase price per unit.
    pub buy_price: Decimal,
    /// Sale price per unit.
    pub sell_price: Decimal,
    /// Buy charges apportioned to this lot.
    pub buy_charges: Decimal,
    /// Sell charges apportioned to this lot.
    pub sell_charges: Decimal,
    /// Cost including buy charges.
    pub cost: Decimal,
    /// Proceeds net of sell charges.
    pub proceeds: Decimal,
    /// Realized gain (proceeds minus cost).
    pub gain: Decimal,
    /// Days between purchase and sale.
    pub holding_days: i64,
    /// `short_term` or `long_term`.
    pub term: String,
}

/// Capital gains of one portfolio for the selected financial year.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioCapitalGainsResponse {
    /// Portfolio base currency.
    pub currency: Currency,
    /// Labels of every financial year with sales, ascending.
    pub financial_years: Vec<String>,
    /// Selected financial year label, when any.
    pub year: Option<String>,
    /// Totals for the selected year (zeros when it has no sales).
    pub summary: Option<FinancialYearGainsDto>,
    /// Realized lots of the selected year, by sale date.
    pub lots: Vec<RealizedLotDto>,
    /// False when any trade in an instrument with realized lots has no itemized fee record.
    pub fees_recorded: bool,
}

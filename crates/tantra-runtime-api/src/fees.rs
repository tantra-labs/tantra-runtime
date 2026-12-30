//! Wire DTOs for per-leg fee breakdowns and `POST /api/v2/fees/estimate`: delivery-equity legs
//! priced with the India fee schedule. Exact `Decimal` strings throughout; pure computation.

use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tantra_core::{CoreError, Currency, FeeBreakdown, InstrumentId, OrderSide};

/// Most legs one fee estimate may price.
pub const MAX_FEE_ESTIMATE_LEGS: usize = 500;

/// Statutory fee components of one order, in the leg's currency.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FeeBreakdownDto {
    /// Broker commission.
    pub brokerage: Decimal,
    /// Securities Transaction Tax.
    pub stt: Decimal,
    /// Exchange transaction charges.
    pub exchange_charges: Decimal,
    /// SEBI turnover fees.
    pub sebi_charges: Decimal,
    /// Stamp duty (buys only).
    pub stamp_duty: Decimal,
    /// GST on brokerage and exchange charges.
    pub gst: Decimal,
    /// Sum of all components.
    pub total: Decimal,
}

impl FeeBreakdownDto {
    /// Flattens a core breakdown.
    ///
    /// # Errors
    /// Propagates [`CoreError`] when the components cannot be summed.
    pub fn try_from_core(fee: &FeeBreakdown) -> Result<Self, CoreError> {
        Ok(Self {
            brokerage: fee.brokerage.amount(),
            stt: fee.stt.amount(),
            exchange_charges: fee.exchange_charges.amount(),
            sebi_charges: fee.sebi_charges.amount(),
            stamp_duty: fee.stamp_duty.amount(),
            gst: fee.gst.amount(),
            total: fee.total()?.amount(),
        })
    }
}

/// One delivery-equity leg to price.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FeeEstimateLegDto {
    /// The instrument.
    pub instrument: InstrumentId,
    /// Buy or sell.
    pub side: OrderSide,
    /// Price per share (positive).
    pub price: Decimal,
    /// Shares (positive).
    pub quantity: Decimal,
}

/// `POST /fees/estimate` request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FeeEstimateRequestDto {
    /// Legs to price (1 to 500).
    pub legs: Vec<FeeEstimateLegDto>,
}

/// One priced leg.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FeeEstimateLegResultDto {
    /// The instrument.
    pub instrument: InstrumentId,
    /// Buy or sell.
    pub side: OrderSide,
    /// Price per share.
    pub price: Decimal,
    /// Shares.
    pub quantity: Decimal,
    /// Fee breakdown of this leg.
    pub fee: FeeBreakdownDto,
}

/// `POST /fees/estimate` response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FeeEstimateResponse {
    /// Currency of every amount.
    pub currency: Currency,
    /// Priced legs, in request order.
    pub legs: Vec<FeeEstimateLegResultDto>,
}

//! `POST /api/v2/fees/estimate`: pure delivery-equity fee pricing with the India schedule.

use axum::response::Response;
use rust_decimal::Decimal;
use serde_json::json;
use tantra_core::{FeeEstimateRequest, FeeProduct, InstrumentKind, Price, Quantity};
use tantra_runtime_api::fees::{
    FeeBreakdownDto, FeeEstimateLegResultDto, FeeEstimateRequestDto, FeeEstimateResponse,
    MAX_FEE_ESTIMATE_LEGS,
};
use tantra_runtime_api::{ErrorCode, ErrorDetail};

use crate::ApiJson;
use crate::market::{failure, success};

fn unprocessable(message: String, reason: &str) -> Response {
    failure(
        axum::http::StatusCode::UNPROCESSABLE_ENTITY,
        ErrorDetail::new(ErrorCode::ValidationInvalidRequest, message)
            .with_context(json!({"reason": reason})),
    )
}

/// `POST /fees/estimate`: prices each leg as delivery equity; no portfolio access, no I/O.
pub(crate) async fn post_fee_estimate(ApiJson(body): ApiJson<FeeEstimateRequestDto>) -> Response {
    if body.legs.is_empty() || body.legs.len() > MAX_FEE_ESTIMATE_LEGS {
        return unprocessable(
            format!("legs must hold 1 to {MAX_FEE_ESTIMATE_LEGS} entries"),
            "invalid_legs",
        );
    }
    let port = tantra_runtime_engine::runtime::quant_adapters::india_fee_schedule();
    let bad = || {
        unprocessable(
            "price and quantity must be positive".to_owned(),
            "invalid_leg",
        )
    };
    let mut currency = None;
    let mut legs = Vec::with_capacity(body.legs.len());
    for leg in body.legs {
        if leg.price <= Decimal::ZERO || leg.quantity <= Decimal::ZERO {
            return bad();
        }
        let (Ok(price), Ok(quantity)) =
            (Price::try_new(leg.price), Quantity::try_new(leg.quantity))
        else {
            return bad();
        };
        let req = FeeEstimateRequest {
            instrument: leg.instrument.clone(),
            instrument_kind: InstrumentKind::Equity,
            side: leg.side,
            price,
            quantity,
            product: FeeProduct::Delivery,
            commodity_class: None,
        };
        let fee = match port.estimate_order_fees(&req) {
            Ok(f) => f,
            Err(e) => {
                return unprocessable(format!("fee estimate failed: {e}"), "fee_estimate_failed");
            }
        };
        let leg_currency = fee.brokerage.currency();
        if *currency.get_or_insert(leg_currency) != leg_currency {
            return unprocessable("legs must share one currency".to_owned(), "mixed_currency");
        }
        let dto = match FeeBreakdownDto::try_from_core(&fee) {
            Ok(d) => d,
            Err(e) => {
                return unprocessable(format!("fee estimate failed: {e}"), "fee_estimate_failed");
            }
        };
        legs.push(FeeEstimateLegResultDto {
            instrument: leg.instrument,
            side: leg.side,
            price: leg.price,
            quantity: leg.quantity,
            fee: dto,
        });
    }
    let Some(currency) = currency else {
        return unprocessable("legs must not be empty".to_owned(), "invalid_legs");
    };
    success(FeeEstimateResponse { currency, legs })
}

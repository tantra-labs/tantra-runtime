//! `GET /positions` wire contract: the response carries the canonical
//! `tantra_core::PortfolioPosition` (root gap 0014 step 4).

use rust_decimal::Decimal;
use tantra_core::{
    Exchange, InstrumentId, Money, PortfolioPosition, PositionSide, Price, Quantity,
};
use tantra_runtime_api::responses::PositionsResponse;

#[test]
fn positions_response_round_trips_core_portfolio_position() {
    let position = PortfolioPosition {
        instrument: InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        side: PositionSide::Long,
        quantity: Quantity::try_new(Decimal::new(1005, 1)).unwrap(),
        avg_price: Price::try_new(Decimal::new(250050, 2)).unwrap(),
        unrealized_pnl: Money::inr(Decimal::new(-1234, 2)),
        realized_pnl: Money::inr(Decimal::new(500, 0)),
    };
    let response = PositionsResponse {
        positions: vec![position],
    };

    let json = serde_json::to_value(&response).unwrap();
    assert!(
        json["positions"][0]["quantity"].is_string(),
        "quantity must serialize as a decimal string: {json}"
    );

    let back: PositionsResponse = serde_json::from_value(json).unwrap();
    assert_eq!(back, response);
}

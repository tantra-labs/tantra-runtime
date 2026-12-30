//! Simulation helpers for backtesting.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tantra_core::uuid::Uuid;
use tantra_core::{Exchange, FillReport, InstrumentId, OrderSide, PositionSide, Price, Quantity};
use tantra_ledger::portfolio::Product;

/// Create a simulated delivery fill for testing (canonical [`FillReport`]).
pub fn simulated_fill(
    instrument: &str,
    side: PositionSide,
    price: Decimal,
    quantity: Decimal,
    timestamp: DateTime<Utc>,
) -> FillReport {
    let nanos = timestamp.timestamp_nanos_opt().unwrap_or(0);
    FillReport::new(
        format!("SIM-{nanos}"),
        format!("SIM-ORD-{nanos}"),
        Uuid::from_u128(u128::try_from(nanos).unwrap_or(0)),
        InstrumentId::try_new(Exchange::Nse, instrument).expect("valid test instrument"),
        match side {
            PositionSide::Long => OrderSide::Buy,
            PositionSide::Short => OrderSide::Sell,
        },
        Price::try_new(price).unwrap(),
        Quantity::try_new(quantity).unwrap(),
        "SIM",
        timestamp,
        "default",
    )
    .with_product(Product::Delivery)
}

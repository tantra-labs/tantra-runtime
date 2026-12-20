//! # 本場・検 tantra-runtime-engine (backtest)
//!
//! Research-live parity event-driven backtesting engine. Indian statutory
//! cost modeling, T+1 settlement timing, and position/PnL tracking are all
//! delegated to `tantra_ledger`/`tantra_ledger::portfolio` — the same canonical
//! implementations the live-trading actor path uses — so a backtest and a live run
//! agree byte-for-byte on cost and settlement math.
//! This crate owns the real NSE trading/holiday calendar
//! (`NseTradingCalendar`), zero-copy Arrow/Parquet catalog ingestion
//! (`CatalogLoader`), and the event-driven simulation loop itself.
//!
//! Event loop:
//! $$\text{MarketEvent} \longrightarrow \text{SignalEvent} \longrightarrow \text{OrderEvent} \longrightarrow \text{FillEvent}$$
//!
//! Uses the identical [`Strategy`] and [`RiskEngine`] traits as live execution.

pub mod calendar;
pub mod catalog;
pub mod engine;
pub mod enhancer;
pub mod events;
pub mod sim;

pub use calendar::{NseTradingCalendar, SessionWindow, TradingHolidayError};
pub use catalog::{
    CatalogError, CatalogInstrumentSummary, CatalogLoader, CatalogVerificationReport, LoadStats,
    decimal_from_f64_lossless,
};
pub use engine::{
    BacktestConfig, BacktestEngine, BacktestError, BacktestResult, QuantityError,
    decimal_qty_to_u64, tax_exchange_for_country,
};
pub use events::{FillEvent, MarketEvent, OrderEvent, SignalEvent};
pub use tantra_core::TradingCalendar;
pub use tantra_ledger::journal::Transaction as LedgerTransaction;
pub use tantra_ledger::portfolio::{
    ClearingCalendar, DematHoldings, FillSettlementResult, SettlementEngine, SettlementInstruction,
};
pub use tantra_market_store::{ManifestCommit, ManifestError, ManifestResolver};

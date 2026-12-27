//! # 本場・役 tantra-runtime-engine (actors)
//!
//! Asynchronous actor runtime and supervision tree for the Tantra Indian equities trading platform.
//!
//! Architecture:
//! - [`MarketDataActor`]: Ingests market data feeds, normalizes broker symbols, and broadcasts ticks.
//! - [`StrategyActor`]: Consumes ticks and bars, evaluates signals, and produces candidate orders.
//! - [`PositionSizingActor`]: Supervised actor dynamically calculating position sizes based on equity and risk budget.
//! - [`RiskActor`]: Wraps [`tantra_risk::RiskEngine`] synchronously to enforce SEBI OTR limits, circuit price bands, and kill switches.
//! - [`ExecutionActor`]: Manages broker order lifecycles, retries, fills, and acks via [`tantra_exec_core::BrokerExecutor`].
//! - [`Supervisor`]: Manages actor supervision trees with graceful shutdown and drain states.
//! - [`PythonStrategyActor`]: Isolated OS thread pool execution model with cooperative Tokio boundary and cancellation tokens.
//! - [`MetricsCollector`]: Prometheus real-time metrics exporter for OTR, latencies, PnL, turnover, mailbox depths, and refusals.
//! - Tracing spans: OpenTelemetry structured tracing spans for distributed order lifecycle and mailbox turnaround.

pub mod account_router;
pub mod broker_events;
pub mod day_end;
pub mod execution;
pub mod exit_check;
mod halt;
pub mod live;
pub mod loss_reporter;
pub mod market_data;
pub mod messages;
pub mod metrics;
pub mod portfolio;
pub mod python;
pub mod risk;
pub mod sizing;
pub mod slo;
pub mod strategy;
pub mod supervisor;
pub mod tracing_spans;

pub use account_router::{
    AccountRoute, AccountRouter, LiveClock, RehydrateOutcome, RouteBuilder, RoutedAccount,
};
pub use broker_events::{
    BoxedStream, BrokerEventOutcome, BrokerOrderIndex, DEFAULT_BROKER_INDEX_CAPACITY, pump_events,
    seed_stream, spawn_execution_pump,
};
pub use day_end::{DEFAULT_ORDER_RETENTION, DayEndReport, DayEndRolloverJob, run_day_end};
pub use execution::ExecutionActor;
pub use exit_check::ExitCheck;
pub use live::{
    ExistingHoldingsPolicy, LiveAccount, LiveExecution, LiveExecutionConfig, LiveShutdownError,
    LiveStartError, Metering, StreamFactory,
};
pub use loss_reporter::LossReporter;
pub use market_data::{BackpressurePolicy, MarketDataActor, SharedSubscriptions};
pub use messages::{
    ActorStatus, ExecutionMsg, MarketDataMsg, PortfolioMsg, PositionSizingMsg, RiskMsg, StrategyMsg,
};
pub use metrics::MetricsCollector;
pub use portfolio::PortfolioActor;
pub use python::{PythonExecutionError, PythonStrategyActor, PythonStrategyEngine};
pub use risk::{
    DEFAULT_ACK_TIMEOUT, DEFAULT_EXIT_CHECK_MIN_INTERVAL, DEFAULT_MAX_IN_FLIGHT,
    DEFAULT_UNKNOWN_ABSENT_GRACE, EXIT_CHECK_TIMEOUT, PendingExit, RiskActor,
};
pub use sizing::PositionSizingActor;
pub use strategy::{Strategy, StrategyActor};
pub use supervisor::{
    ExecutionRestore, RestartStrategy, ShutdownError, SupervisionPolicy, Supervisor,
    SupervisorConfig, SupervisorError,
};
pub use tracing_spans::*;

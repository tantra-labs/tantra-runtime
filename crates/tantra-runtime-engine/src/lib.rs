//! Tantra runtime engine: actor runtime, strategy runner, backtest engine,
//! job scheduler, and testing support, merged from the former
//! `tantra-runtime-{actors,strategy,backtest,jobs,testing}` crates
//! (plan 0026 Phase 4).

pub mod actors;
pub mod backtest;
pub mod chat;
pub mod exec;
pub mod inproc;
pub mod jobs;
pub mod portfolio;
pub mod research;
pub mod runtime;
pub mod strategy;
pub mod testing;

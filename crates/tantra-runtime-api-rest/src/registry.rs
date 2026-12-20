//! The Rust-registered strategies a run can execute (ADR 0017 decision 6).
//!
//! A strategy with no entry here is refused at admission with a typed 422, not at run time.

use serde_json::json;
use tantra_core::InstrumentId;
use tantra_runtime_api::parse_timeframe;
use tantra_runtime_api::{ErrorCode, ErrorDetail};
use tantra_runtime_engine::strategy::{
    BuyAndHold, RsiReversal, SipRebalancer, SmaCrossover, Strategy, StrategyIr, StrategyManifest,
    Subscriptions, TimeframeSpec, Universe,
};

/// Order quantity of every registered strategy until strategy parameters are on the wire.
fn default_quantity() -> tantra_core::Quantity {
    tantra_core::Quantity::from_u64(10)
}

/// Converts the REST contract's bar-aggregation unit (`tantra_runtime_api::wire::BarAggregation`) to
/// `tantra-nou-strategy`'s own, unrelated `BarAggregation` (a strategy-manifest concept with
/// no `tantra_core` or wire equivalent; see its doc comment). That enum has no `Month`
/// variant, so a month-aggregation `bar_spec` is refused as a 422 rather than silently
/// mapped onto some other unit.
fn to_strategy_aggregation(
    aggregation: tantra_runtime_api::wire::BarAggregation,
) -> Result<tantra_runtime_engine::strategy::BarAggregation, ErrorDetail> {
    use tantra_runtime_api::wire::BarAggregation as Api;
    use tantra_runtime_engine::strategy::BarAggregation as Strategy;
    match aggregation {
        Api::Second => Ok(Strategy::Second),
        Api::Minute => Ok(Strategy::Minute),
        Api::Hour => Ok(Strategy::Hour),
        Api::Day => Ok(Strategy::Day),
        Api::Week => Ok(Strategy::Week),
        Api::Month => Err(ErrorDetail::new(
            ErrorCode::ValidationInvalidRequest,
            "bar_spec of month aggregation has no equivalent strategy timeframe".to_string(),
        )
        .with_context(json!({"field": "bar_spec", "reason": "unsupported_aggregation"}))),
    }
}

/// The set of strategies implemented in Rust, by name.
#[derive(Clone, Debug, Default)]
pub struct StrategyRegistry {
    names: Vec<&'static str>,
}

impl StrategyRegistry {
    /// The strategies shipped in `tantra-strategy`.
    pub fn builtin() -> Self {
        Self {
            names: vec![
                "buy_and_hold",
                "rsi_reversal",
                "sip_rebalancer",
                "sma_crossover",
            ],
        }
    }

    /// Registered names, sorted.
    pub fn names(&self) -> Vec<&'static str> {
        self.names.clone()
    }

    /// Whether `name` is registered.
    pub fn contains(&self, name: &str) -> bool {
        self.names.contains(&name) || name == "sma_cross"
    }

    /// Whether `name` trades a multi-instrument universe.
    pub fn is_multi_instrument(&self, name: &str) -> bool {
        name == "sip_rebalancer"
    }

    /// Refuses a universe the strategy cannot run on: single-instrument strategies need
    /// exactly one instrument.
    pub fn check_universe(
        &self,
        name: &str,
        instruments: &[InstrumentId],
    ) -> Result<(), ErrorDetail> {
        if self.is_multi_instrument(name) || instruments.len() == 1 {
            return Ok(());
        }
        Err(ErrorDetail::new(
            ErrorCode::ValidationInvalidRequest,
            format!("strategy {name} runs on exactly one instrument"),
        )
        .with_context(json!({"field": "universe", "reason": "unsupported_universe"})))
    }

    /// Builds the strategy `name` over `instruments`. The named strategies have no random
    /// component, so `seed` is accepted for the factory shape and ignored.
    pub fn build(
        &self,
        name: &str,
        instruments: &[InstrumentId],
        seed: u64,
    ) -> Option<Box<dyn Strategy>> {
        let _ = seed;
        if name == "sip_rebalancer" {
            return Some(Box::new(SipRebalancer::new(instruments.to_vec())));
        }
        // A single-instrument strategy never silently runs on the first entry of a
        // list: `check_universe` refuses lists at submit, and this refuses them here.
        let [instrument] = instruments else {
            return None;
        };
        let instrument = instrument.clone();
        Some(match name {
            "buy_and_hold" => Box::new(BuyAndHold::new(instrument, default_quantity())),
            "rsi_reversal" => Box::new(RsiReversal::new(
                instrument,
                14,
                30.0,
                70.0,
                default_quantity(),
            )),
            "sma_crossover" | "sma_cross" => {
                Box::new(SmaCrossover::new(instrument, 3, 8, default_quantity()))
            }
            _ => return None,
        })
    }

    /// The IR a registered strategy runs under: an explicit universe on the
    /// bar timeframe `bar_spec`.
    pub fn ir_for(
        &self,
        name: &str,
        instruments: &[InstrumentId],
        bar_spec: &str,
    ) -> Result<StrategyIr, ErrorDetail> {
        let field_error = |field: &str, reason: &str, message: String| {
            ErrorDetail::new(ErrorCode::ValidationInvalidRequest, message)
                .with_context(json!({"field": field, "reason": reason}))
        };
        if !self.contains(name) {
            return Err(field_error(
                "strategy",
                "unknown_strategy",
                format!("strategy {name:?} is not registered"),
            ));
        }
        let spec = parse_timeframe(bar_spec)
            .map_err(|e| field_error("bar_spec", "invalid_bar_spec", e.message))?;
        let interval = u32::try_from(spec.step()).map_err(|_| {
            field_error("bar_spec", "invalid_bar_spec", "bar step too large".into())
        })?;
        let aggregation = to_strategy_aggregation(spec.aggregation())?;
        let manifest = StrategyManifest::new(
            name,
            format!("registered:{name}"),
            Universe::Explicit(instruments.to_vec()),
            TimeframeSpec::new(interval, aggregation),
        )
        .with_subscriptions(Subscriptions {
            instruments: instruments.to_vec(),
            quotes: false,
            trades: false,
        });
        StrategyIr::compile(manifest).map_err(|e| {
            ErrorDetail::new(ErrorCode::InternalError, e.to_string())
                .with_context(json!({"reason": "registered_ir"}))
        })
    }
}

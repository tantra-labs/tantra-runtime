//! The Rust-registered strategies a run can execute (ADR 0017 decision 6).
//!
//! A strategy with no entry here is refused at admission with a typed 422, not at run time.

use std::collections::BTreeMap;
use std::str::FromStr;

use crate::strategy::{
    BuyAndHold, CoreSwingRotation, EqualWeightLotSipRebalancer, RsiReversal, SipRebalancer,
    SmaCrossover, Strategy, StrategyIr, StrategyManifest, Subscriptions, TimeframeSpec, Universe,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::{Value, json};
use tantra_core::{InstrumentId, Quantity};
use tantra_runtime_api::parse_timeframe;
use tantra_runtime_api::{
    BuiltinStrategyDto, ErrorCode, ErrorDetail, StrategyParameterKind, StrategyParameterSpec,
};

fn param_error(param: &str, reason: &str, message: impl Into<String>) -> ErrorDetail {
    ErrorDetail::new(ErrorCode::ValidationInvalidRequest, message.into())
        .with_context(json!({"field": "params", "parameter": param, "reason": reason}))
}

fn parse_decimal_value(v: &Value) -> Option<Decimal> {
    match v {
        Value::Number(n) => Decimal::from_str(&n.to_string()).ok(),
        Value::String(s) => Decimal::from_str(s.trim()).ok(),
        _ => None,
    }
}

fn parse_int_param(
    params: &BTreeMap<String, Value>,
    name: &str,
    default: i64,
    min: i64,
    max: i64,
) -> Result<i64, ErrorDetail> {
    let Some(raw) = params.get(name) else {
        return Ok(default);
    };
    let val = raw.as_i64().ok_or_else(|| {
        param_error(
            name,
            "invalid_type",
            format!("parameter {name} must be an integer"),
        )
    })?;
    if val < min || val > max {
        return Err(param_error(
            name,
            "out_of_range",
            format!("parameter {name} must be between {min} and {max}, got {val}"),
        ));
    }
    Ok(val)
}

fn parse_decimal_param(
    params: &BTreeMap<String, Value>,
    name: &str,
    default: Decimal,
    min: Decimal,
    max: Option<Decimal>,
) -> Result<Decimal, ErrorDetail> {
    let Some(raw) = params.get(name) else {
        return Ok(default);
    };
    let val = parse_decimal_value(raw).ok_or_else(|| {
        param_error(
            name,
            "invalid_type",
            format!("parameter {name} must be a decimal number"),
        )
    })?;
    if val < min {
        return Err(param_error(
            name,
            "out_of_range",
            format!("parameter {name} must be >= {min}, got {val}"),
        ));
    }
    if let Some(hi) = max
        && val > hi
    {
        return Err(param_error(
            name,
            "out_of_range",
            format!("parameter {name} must be <= {hi}, got {val}"),
        ));
    }
    Ok(val)
}

fn parse_bool_param(
    params: &BTreeMap<String, Value>,
    name: &str,
    default: bool,
) -> Result<bool, ErrorDetail> {
    let Some(raw) = params.get(name) else {
        return Ok(default);
    };
    raw.as_bool().ok_or_else(|| {
        param_error(
            name,
            "invalid_type",
            format!("parameter {name} must be a boolean"),
        )
    })
}

fn parse_quantity_param(
    params: &BTreeMap<String, Value>,
    name: &str,
    default: Decimal,
    min: Decimal,
) -> Result<Quantity, ErrorDetail> {
    let qty_dec = parse_decimal_param(params, name, default, min, None)?;
    Quantity::try_new(qty_dec).map_err(|e| {
        param_error(
            name,
            "invalid_quantity",
            format!("parameter {name} is not a valid quantity: {e}"),
        )
    })
}

/// Converts the REST contract's bar-aggregation unit (`tantra_runtime_api::wire::BarAggregation`) to
/// `tantra-nou-strategy`'s own, unrelated `BarAggregation` (a strategy-manifest concept with
/// no `tantra_core` or wire equivalent; see its doc comment). That enum has no `Month`
/// variant, so a month-aggregation `bar_spec` is refused as a 422 rather than silently
/// mapped onto some other unit.
fn to_strategy_aggregation(
    aggregation: tantra_runtime_api::wire::BarAggregation,
) -> Result<crate::strategy::BarAggregation, ErrorDetail> {
    use crate::strategy::BarAggregation as Strategy;
    use tantra_runtime_api::wire::BarAggregation as Api;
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
                "core_swing_rotation",
                "equal_weight_lot_sip",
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
        matches!(
            name,
            "sip_rebalancer" | "equal_weight_lot_sip" | "core_swing_rotation"
        )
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

    /// Parameter specifications for a built-in strategy.
    pub fn parameter_specs(&self, name: &str) -> Vec<StrategyParameterSpec> {
        match name {
            "buy_and_hold" => vec![StrategyParameterSpec {
                name: "quantity".to_string(),
                kind: StrategyParameterKind::Decimal,
                default: json!(10),
                min: Some(json!(1)),
                max: None,
                description: "Order quantity to buy and hold".to_string(),
            }],
            "rsi_reversal" => vec![
                StrategyParameterSpec {
                    name: "period".to_string(),
                    kind: StrategyParameterKind::Int,
                    default: json!(14),
                    min: Some(json!(2)),
                    max: Some(json!(200)),
                    description: "RSI lookback period in bars".to_string(),
                },
                StrategyParameterSpec {
                    name: "oversold".to_string(),
                    kind: StrategyParameterKind::Decimal,
                    default: json!(30),
                    min: Some(json!(1)),
                    max: Some(json!(49)),
                    description: "Oversold RSI threshold for long entries".to_string(),
                },
                StrategyParameterSpec {
                    name: "overbought".to_string(),
                    kind: StrategyParameterKind::Decimal,
                    default: json!(70),
                    min: Some(json!(51)),
                    max: Some(json!(99)),
                    description: "Overbought RSI threshold for exits".to_string(),
                },
                StrategyParameterSpec {
                    name: "quantity".to_string(),
                    kind: StrategyParameterKind::Decimal,
                    default: json!(10),
                    min: Some(json!(1)),
                    max: None,
                    description: "Order quantity per trade".to_string(),
                },
            ],
            "sma_crossover" | "sma_cross" => vec![
                StrategyParameterSpec {
                    name: "fast_period".to_string(),
                    kind: StrategyParameterKind::Int,
                    default: json!(3),
                    min: Some(json!(1)),
                    max: Some(json!(100)),
                    description: "Fast SMA period in bars".to_string(),
                },
                StrategyParameterSpec {
                    name: "slow_period".to_string(),
                    kind: StrategyParameterKind::Int,
                    default: json!(8),
                    min: Some(json!(2)),
                    max: Some(json!(300)),
                    description: "Slow SMA period in bars".to_string(),
                },
                StrategyParameterSpec {
                    name: "quantity".to_string(),
                    kind: StrategyParameterKind::Decimal,
                    default: json!(10),
                    min: Some(json!(1)),
                    max: None,
                    description: "Order quantity per trade".to_string(),
                },
            ],
            "sip_rebalancer" => Vec::new(),
            "equal_weight_lot_sip" => vec![
                StrategyParameterSpec {
                    name: "lots".to_string(),
                    kind: StrategyParameterKind::Decimal,
                    default: json!(1),
                    min: Some(json!(0)),
                    max: Some(json!(1_000_000)),
                    description: "Number of equal-weight lot tranches per SIP".to_string(),
                },
                StrategyParameterSpec {
                    name: "ignore_unaffordable".to_string(),
                    kind: StrategyParameterKind::Bool,
                    default: json!(false),
                    min: None,
                    max: None,
                    description: "Drop instruments whose price exceeds the first-tranche target"
                        .to_string(),
                },
                StrategyParameterSpec {
                    name: "sweep_residual".to_string(),
                    kind: StrategyParameterKind::Bool,
                    default: json!(true),
                    min: None,
                    max: None,
                    description: "Sweep residual cash one share at a time into underweight names"
                        .to_string(),
                },
                StrategyParameterSpec {
                    name: "rebalance_after_sip".to_string(),
                    kind: StrategyParameterKind::Bool,
                    default: json!(true),
                    min: None,
                    max: None,
                    description: "Rebalance existing holdings (allowing sells) after each SIP"
                        .to_string(),
                },
            ],
            "core_swing_rotation" => vec![
                StrategyParameterSpec {
                    name: "core_weight".to_string(),
                    kind: StrategyParameterKind::Decimal,
                    default: json!(0.7),
                    min: Some(json!(0)),
                    max: Some(json!(1)),
                    description: "Target portfolio weight for the core sleeve".to_string(),
                },
                StrategyParameterSpec {
                    name: "lookback".to_string(),
                    kind: StrategyParameterKind::Int,
                    default: json!(20),
                    min: Some(json!(2)),
                    max: Some(json!(252)),
                    description: "Momentum and SMA lookback window in bars".to_string(),
                },
                StrategyParameterSpec {
                    name: "rebalance_band".to_string(),
                    kind: StrategyParameterKind::Decimal,
                    default: json!(0.05),
                    min: Some(json!(0)),
                    max: Some(json!(0.5)),
                    description: "Weight drift threshold that triggers rebalancing".to_string(),
                },
            ],
            _ => Vec::new(),
        }
    }

    /// Metadata DTOs for every built-in strategy.
    pub fn builtin_dtos(&self) -> Vec<BuiltinStrategyDto> {
        self.names
            .iter()
            .map(|&name| {
                let description = match name {
                    "buy_and_hold" => "Buys a fixed quantity on the first bar and holds",
                    "rsi_reversal" => {
                        "Mean-reversion strategy using RSI oversold/overbought thresholds"
                    }
                    "sma_crossover" => "Trend-following fast/slow simple moving average crossover",
                    "sip_rebalancer" => "Equal-weight buy-only SIP rebalancer across a universe",
                    "equal_weight_lot_sip" => {
                        "Equal-weight whole-share lot SIP rebalancer with late-listing tolerance"
                    }
                    "core_swing_rotation" => {
                        "Core sleeve plus momentum-rotated swing sleeve above lookback SMA"
                    }
                    _ => "Built-in strategy",
                };
                BuiltinStrategyDto {
                    name: name.to_string(),
                    multi_instrument: self.is_multi_instrument(name),
                    description: description.to_string(),
                    parameters: self.parameter_specs(name),
                }
            })
            .collect()
    }

    /// Builds the strategy `name` over `instruments` with validated `params`.
    pub fn build_with_params(
        &self,
        name: &str,
        instruments: &[InstrumentId],
        seed: u64,
        params: &BTreeMap<String, Value>,
    ) -> Result<Box<dyn Strategy>, ErrorDetail> {
        let _ = seed;
        if !self.contains(name) {
            return Err(ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("strategy {name:?} is not registered"),
            )
            .with_context(json!({"field": "strategy", "reason": "unknown_strategy"})));
        }

        self.check_universe(name, instruments)?;

        let specs = self.parameter_specs(name);
        for key in params.keys() {
            if !specs.iter().any(|s| s.name == *key) {
                return Err(param_error(
                    key,
                    "unknown_parameter",
                    format!("unknown parameter {key:?} for strategy {name}"),
                ));
            }
        }

        match name {
            "sip_rebalancer" => Ok(Box::new(SipRebalancer::new(instruments.to_vec()))),
            "equal_weight_lot_sip" => {
                let lots = parse_decimal_param(
                    params,
                    "lots",
                    Decimal::ONE,
                    Decimal::ZERO,
                    Some(Decimal::from(1_000_000)),
                )?;
                let ignore_unaffordable = parse_bool_param(params, "ignore_unaffordable", false)?;
                let sweep_residual = parse_bool_param(params, "sweep_residual", true)?;
                let rebalance_after_sip = parse_bool_param(params, "rebalance_after_sip", true)?;
                Ok(Box::new(
                    EqualWeightLotSipRebalancer::new(instruments.to_vec())
                        .with_lots(lots)
                        .with_ignore_unaffordable(ignore_unaffordable)
                        .with_sweep_residual(sweep_residual)
                        .with_rebalance_after_sip(rebalance_after_sip),
                ))
            }
            "core_swing_rotation" => {
                let core_weight = parse_decimal_param(
                    params,
                    "core_weight",
                    Decimal::new(7, 1),
                    Decimal::ZERO,
                    Some(Decimal::ONE),
                )?;
                let lookback = parse_int_param(params, "lookback", 20, 2, 252)? as usize;
                let rebalance_band = parse_decimal_param(
                    params,
                    "rebalance_band",
                    Decimal::new(5, 2),
                    Decimal::ZERO,
                    Some(Decimal::new(5, 1)),
                )?;
                Ok(Box::new(
                    CoreSwingRotation::new(instruments.to_vec())
                        .with_core_weight(core_weight)
                        .with_lookback(lookback)
                        .with_rebalance_band(rebalance_band),
                ))
            }
            "buy_and_hold" => {
                let [instrument] = instruments else {
                    return Err(ErrorDetail::new(
                        ErrorCode::ValidationInvalidRequest,
                        format!("strategy {name} runs on exactly one instrument"),
                    ));
                };
                let qty =
                    parse_quantity_param(params, "quantity", Decimal::from(10), Decimal::ONE)?;
                Ok(Box::new(BuyAndHold::new(instrument.clone(), qty)))
            }
            "rsi_reversal" => {
                let [instrument] = instruments else {
                    return Err(ErrorDetail::new(
                        ErrorCode::ValidationInvalidRequest,
                        format!("strategy {name} runs on exactly one instrument"),
                    ));
                };
                let period = parse_int_param(params, "period", 14, 2, 200)? as usize;
                let oversold = parse_decimal_param(
                    params,
                    "oversold",
                    Decimal::from(30),
                    Decimal::ONE,
                    Some(Decimal::from(49)),
                )?;
                let overbought = parse_decimal_param(
                    params,
                    "overbought",
                    Decimal::from(70),
                    Decimal::from(51),
                    Some(Decimal::from(99)),
                )?;
                let qty =
                    parse_quantity_param(params, "quantity", Decimal::from(10), Decimal::ONE)?;
                Ok(Box::new(RsiReversal::new(
                    instrument.clone(),
                    period,
                    oversold.to_f64().unwrap_or(30.0),
                    overbought.to_f64().unwrap_or(70.0),
                    qty,
                )))
            }
            "sma_crossover" | "sma_cross" => {
                let [instrument] = instruments else {
                    return Err(ErrorDetail::new(
                        ErrorCode::ValidationInvalidRequest,
                        format!("strategy {name} runs on exactly one instrument"),
                    ));
                };
                let fast_period = parse_int_param(params, "fast_period", 3, 1, 100)? as usize;
                let slow_period = parse_int_param(params, "slow_period", 8, 2, 300)? as usize;
                if fast_period >= slow_period {
                    return Err(param_error(
                        "fast_period",
                        "invalid_period_order",
                        format!(
                            "fast_period ({fast_period}) must be less than slow_period ({slow_period})"
                        ),
                    ));
                }
                let qty =
                    parse_quantity_param(params, "quantity", Decimal::from(10), Decimal::ONE)?;
                Ok(Box::new(SmaCrossover::new(
                    instrument.clone(),
                    fast_period,
                    slow_period,
                    qty,
                )))
            }
            _ => Err(ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("strategy {name:?} is not registered"),
            )
            .with_context(json!({"field": "strategy", "reason": "unknown_strategy"}))),
        }
    }

    /// Builds the strategy `name` over `instruments`. The named strategies have no random
    /// component, so `seed` is accepted for the factory shape and ignored.
    pub fn build(
        &self,
        name: &str,
        instruments: &[InstrumentId],
        seed: u64,
    ) -> Option<Box<dyn Strategy>> {
        self.build_with_params(name, instruments, seed, &BTreeMap::new())
            .ok()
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

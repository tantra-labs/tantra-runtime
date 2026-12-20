//! Real engines behind the `tantra-agent` quant ports (tantra-agent gap 0022; runtime plan 0014 B3).
//! The agent tier never depends on `tantra-ledger-allocation` or
//! `tantra-market-compute::finance::pricing` (Agent Rules R1/R4); this composition root does.

use std::sync::Arc;

use tantra_agent_core::quant_ports::{
    AllocationEnginePort, AllocationObjectiveSpec, AllocationProblem, MultiPeriodConfig,
    MultiPeriodPlan, MultiPeriodStep, OptionGreeks, OptionPricingParams, OptionPricingPort,
    QuantPortError,
};
use tantra_core::InstrumentId;
use tantra_ledger::allocation::{
    AllocationError, AllocationObjective, Constraint, MpoConfig, PortfolioState,
};
use tantra_market_compute::finance::pricing::{BlackScholesModel, PriceParams, PricingModel};

use rust_decimal::Decimal;
use std::collections::BTreeMap;

/// `AllocationEnginePort` backed by `tantra-ledger-allocation`.
#[derive(Debug, Clone, Copy, Default)]
pub struct LedgerAllocationEngine;

/// `OptionPricingPort` backed by the Black-Scholes model in `tantra-market-compute::finance::pricing`.
#[derive(Debug, Clone, Copy, Default)]
pub struct BlackScholesPricing;

/// The statutory India fee schedule for `research_calc`.
pub fn india_fee_schedule() -> Arc<dyn tantra_core::ports::FeeSchedulePort> {
    Arc::new(tantra_market_compute::finance::IndiaFeeSchedule::default())
}

fn map_err(e: AllocationError) -> QuantPortError {
    match e {
        AllocationError::InvalidArgument(m) => QuantPortError::InvalidArgument(m),
        AllocationError::InfeasibleConstraints(m) => QuantPortError::Infeasible(m),
        AllocationError::NotImplemented(m) => QuantPortError::NotImplemented(m),
        AllocationError::SingularCovariance => QuantPortError::SingularCovariance,
        AllocationError::InsufficientHistory { needed, got } => {
            QuantPortError::InsufficientHistory { needed, got }
        }
    }
}

fn objective(spec: &AllocationObjectiveSpec) -> AllocationObjective {
    match spec {
        AllocationObjectiveSpec::MeanVariance { risk_free_rate } => {
            AllocationObjective::MeanVariance {
                risk_free_rate: *risk_free_rate,
            }
        }
        AllocationObjectiveSpec::RiskParity => AllocationObjective::RiskParity,
        AllocationObjectiveSpec::Hrp => AllocationObjective::Hrp,
    }
}

fn constraints(p: &AllocationProblem) -> Vec<Constraint> {
    p.weight_bounds
        .iter()
        .map(|b| Constraint::WeightBounds {
            instrument: b.instrument.clone(),
            min: b.min,
            max: b.max,
        })
        .collect()
}

fn state(p: &AllocationProblem) -> PortfolioState {
    PortfolioState {
        as_of: p.as_of,
        instruments: p.instruments.clone(),
        current_weights: p.current_weights.clone(),
        expected_returns: p.expected_returns.clone(),
        covariance: p.covariance.clone(),
    }
}

impl AllocationEnginePort for LedgerAllocationEngine {
    fn optimize(
        &self,
        problem: &AllocationProblem,
    ) -> Result<BTreeMap<InstrumentId, Decimal>, QuantPortError> {
        tantra_ledger::allocation::optimize(
            objective(&problem.objective),
            &constraints(problem),
            &state(problem),
        )
        .map(|r| r.weights)
        .map_err(map_err)
    }

    fn multi_period_optimize(
        &self,
        problem: &AllocationProblem,
        config: &MultiPeriodConfig,
    ) -> Result<MultiPeriodPlan, QuantPortError> {
        let cfg = MpoConfig {
            periods: config.periods,
            transaction_cost: config.transaction_cost,
            turnover_penalty: config.turnover_penalty,
            max_turnover_per_period: config.max_turnover_per_period,
            ..Default::default()
        };
        let r = tantra_ledger::allocation::multi_period_optimize(
            objective(&problem.objective),
            &constraints(problem),
            &state(problem),
            &cfg,
        )
        .map_err(map_err)?;
        Ok(MultiPeriodPlan {
            steps: r
                .steps
                .into_iter()
                .map(|s| MultiPeriodStep {
                    period: s.period,
                    target_weights: s.target_weights,
                    turnover: s.turnover,
                    transaction_cost_incurred: s.transaction_cost_incurred,
                })
                .collect(),
            total_transaction_cost: r.total_transaction_cost,
            total_turnover: r.total_turnover,
        })
    }
}

impl OptionPricingPort for BlackScholesPricing {
    fn greeks(&self, params: &OptionPricingParams) -> Result<OptionGreeks, QuantPortError> {
        let p = PriceParams {
            spot: params.spot,
            strike: params.strike,
            time_to_expiry: params.time_to_expiry,
            risk_free_rate: params.risk_free_rate,
            dividend_yield: params.dividend_yield,
            volatility: params.volatility,
            option_type: params.option_type,
        };
        let g = BlackScholesModel
            .greeks(&p)
            .map_err(|e| QuantPortError::Calculation(e.to_string()))?;
        Ok(OptionGreeks {
            price: g.price,
            delta: g.delta,
            gamma: g.gamma,
            theta: g.theta,
            vega: g.vega,
            rho: g.rho,
        })
    }
}

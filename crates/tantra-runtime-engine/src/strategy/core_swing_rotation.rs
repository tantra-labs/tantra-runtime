//! Core-and-swing momentum rotation strategy.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{Bar, InstrumentId, Quantity};

use crate::strategy::Strategy;
use crate::strategy::context::StrategyContext;
use crate::strategy::error::Result;
use crate::strategy::intent::OrderIntent;

/// Core-and-swing momentum rotation strategy.
///
/// Splits the portfolio into:
/// - a **core sleeve** of weight `core_weight` allocated to the first
///   instrument in the universe (when `core_weight > 0`), and
/// - a **swing sleeve** of weight `1 - core_weight` rotated into the
///   highest-momentum instrument over `lookback` bars that is trading above its
///   `lookback`-bar simple moving average.
///
/// Rebalances (sells first, then buys) whenever any instrument's weight drift
/// exceeds `rebalance_band`.
pub struct CoreSwingRotation {
    instruments: Vec<InstrumentId>,
    core_weight: Decimal,
    lookback: usize,
    rebalance_band: Decimal,
    history: BTreeMap<InstrumentId, VecDeque<Decimal>>,
    last_close: BTreeMap<InstrumentId, Decimal>,
    instant: Option<DateTime<Utc>>,
    seen_at_instant: BTreeSet<InstrumentId>,
}

impl CoreSwingRotation {
    /// Creates a core-swing rotation strategy over `instruments` (duplicates
    /// removed, order kept) with default parameters (`core_weight = 0.7`,
    /// `lookback = 20`, `rebalance_band = 0.05`).
    pub fn new(instruments: Vec<InstrumentId>) -> Self {
        let mut unique: Vec<InstrumentId> = Vec::with_capacity(instruments.len());
        for id in instruments {
            if !unique.contains(&id) {
                unique.push(id);
            }
        }
        Self {
            instruments: unique,
            core_weight: Decimal::new(7, 1),
            lookback: 20,
            rebalance_band: Decimal::new(5, 2),
            history: BTreeMap::new(),
            last_close: BTreeMap::new(),
            instant: None,
            seen_at_instant: BTreeSet::new(),
        }
    }

    /// Sets the core sleeve target weight (clamped to `0..=1`).
    pub fn with_core_weight(mut self, core_weight: Decimal) -> Self {
        self.core_weight = core_weight.clamp(Decimal::ZERO, Decimal::ONE);
        self
    }

    /// Sets the momentum / SMA lookback window in bars (clamped to `2..=252`).
    pub fn with_lookback(mut self, lookback: usize) -> Self {
        self.lookback = lookback.clamp(2, 252);
        self
    }

    /// Sets the weight-drift rebalance threshold (clamped to `0..=0.5`).
    pub fn with_rebalance_band(mut self, rebalance_band: Decimal) -> Self {
        self.rebalance_band = rebalance_band.clamp(Decimal::ZERO, Decimal::new(5, 1));
        self
    }

    /// Returns the deduplicated universe.
    pub fn instruments(&self) -> &[InstrumentId] {
        &self.instruments
    }

    /// Returns the configured core sleeve weight.
    pub fn core_weight(&self) -> Decimal {
        self.core_weight
    }

    /// Returns the configured lookback window in bars.
    pub fn lookback(&self) -> usize {
        self.lookback
    }

    /// Returns the configured rebalance drift band.
    pub fn rebalance_band(&self) -> Decimal {
        self.rebalance_band
    }

    fn compute_target_weights(&self) -> BTreeMap<InstrumentId, Decimal> {
        let mut weights: BTreeMap<InstrumentId, Decimal> = BTreeMap::new();

        if self.core_weight > Decimal::ZERO
            && let Some(core) = self.instruments.first()
            && self.last_close.contains_key(core)
        {
            weights.insert(core.clone(), self.core_weight);
        }

        let swing_weight = Decimal::ONE - self.core_weight;
        if swing_weight > Decimal::ZERO {
            let mut best: Option<(Decimal, usize, InstrumentId)> = None;
            for (idx, id) in self.instruments.iter().enumerate() {
                let Some(hist) = self.history.get(id) else {
                    continue;
                };
                if hist.len() < self.lookback {
                    continue;
                }
                let Some(&first) = hist.front() else {
                    continue;
                };
                let Some(&last) = hist.back() else {
                    continue;
                };
                if first <= Decimal::ZERO {
                    continue;
                }
                let sum: Decimal = hist.iter().copied().sum();
                let sma = sum / Decimal::from(hist.len() as u64);
                if last <= sma {
                    continue;
                }
                let momentum = (last - first) / first;
                let replace = match &best {
                    None => true,
                    Some((best_mom, best_idx, _)) => {
                        momentum > *best_mom || (momentum == *best_mom && idx < *best_idx)
                    }
                };
                if replace {
                    best = Some((momentum, idx, id.clone()));
                }
            }

            if let Some((_, _, winner)) = best {
                *weights.entry(winner).or_insert(Decimal::ZERO) += swing_weight;
            }
        }

        weights
    }

    fn rebalance(&self, ctx: &mut dyn StrategyContext) {
        if self.last_close.is_empty() || self.last_close.keys().any(|i| ctx.busy(i)) {
            return;
        }

        let cash = ctx.cash().amount();
        let mut equity = cash;
        for (id, close) in &self.last_close {
            equity += ctx.position(id).max(Decimal::ZERO) * *close;
        }
        if equity <= Decimal::ZERO {
            return;
        }

        let target_weights = self.compute_target_weights();

        // Check whether any instrument's weight drift exceeds `rebalance_band`.
        let needs_rebalance = self.last_close.iter().any(|(id, close)| {
            let held_val = ctx.position(id).max(Decimal::ZERO) * *close;
            let current_w = held_val / equity;
            let target_w = target_weights.get(id).copied().unwrap_or(Decimal::ZERO);
            (current_w - target_w).abs() > self.rebalance_band
        });

        if !needs_rebalance {
            return;
        }

        let mut sells: Vec<(InstrumentId, Quantity, Decimal)> = Vec::new();
        let mut buys: Vec<(InstrumentId, Decimal, Decimal, Decimal)> = Vec::new();

        for (id, close) in &self.last_close {
            if *close <= Decimal::ZERO {
                continue;
            }
            let lot = ctx
                .instrument(id)
                .map(|m| m.lot_size.value())
                .unwrap_or(Decimal::ONE);
            if lot <= Decimal::ZERO {
                continue;
            }
            let target_w = target_weights.get(id).copied().unwrap_or(Decimal::ZERO);
            let target_val = equity * target_w;
            let target_lots = (target_val / (*close * lot)).floor();
            let target_qty = target_lots * lot;
            let current_qty = ctx.position(id).max(Decimal::ZERO);

            if current_qty > target_qty {
                let sell_qty = current_qty - target_qty;
                if let Ok(q) = Quantity::try_new(sell_qty) {
                    sells.push((id.clone(), q, sell_qty * *close));
                }
            } else if target_qty > current_qty {
                buys.push((id.clone(), target_qty - current_qty, *close, lot));
            }
        }

        let mut remaining = cash * dec!(0.99);
        for (id, q, proceeds) in sells {
            ctx.submit(OrderIntent::market_sell(id, q));
            remaining += proceeds * dec!(0.99);
        }

        for (id, desired_qty, close, lot) in buys {
            let max_lots = (remaining / (close * lot)).floor().max(Decimal::ZERO);
            let buy_qty = desired_qty.min(max_lots * lot);
            if buy_qty > Decimal::ZERO
                && let Ok(q) = Quantity::try_new(buy_qty)
            {
                ctx.submit(OrderIntent::market_buy(id, q));
                remaining -= buy_qty * close;
            }
        }
    }
}

impl Strategy for CoreSwingRotation {
    fn name(&self) -> &str {
        "core_swing_rotation"
    }

    fn on_bar(&mut self, ctx: &mut dyn StrategyContext, bar: &Bar) -> Result<()> {
        if self.instant != Some(bar.timestamp) {
            self.instant = Some(bar.timestamp);
            self.seen_at_instant.clear();
        }

        if self.instruments.contains(&bar.instrument) {
            let close = bar.close.value();
            self.last_close.insert(bar.instrument.clone(), close);
            let hist = self.history.entry(bar.instrument.clone()).or_default();
            hist.push_back(close);
            while hist.len() > self.lookback {
                hist.pop_front();
            }
            self.seen_at_instant.insert(bar.instrument.clone());
        }

        if !self.last_close.is_empty()
            && self
                .last_close
                .keys()
                .all(|i| self.seen_at_instant.contains(i))
        {
            self.rebalance(ctx);
        }

        Ok(())
    }
}

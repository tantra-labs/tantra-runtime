//! Equal-weight lot-based SIP rebalancer with late-listing tolerance.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tantra_core::{Bar, CashFlowEvent, Currency, InstrumentId, Money, Price, Quantity};
use tantra_ledger::allocation::{
    RebalanceConfig, prune_unaffordable_first_tranche, rebalance_equal_weight_lot_pool,
};

use crate::runtime::quant_adapters::india_fee_schedule;
use crate::strategy::Strategy;
use crate::strategy::context::StrategyContext;
use crate::strategy::error::Result;
use crate::strategy::intent::OrderIntent;

/// Equal-weight, whole-share lot SIP rebalancer with late-listing tolerance.
///
/// Unlike [`crate::strategy::SipRebalancer`], this strategy does not block
/// indefinitely waiting for late-listing instruments that have never printed a
/// bar yet. Once every instrument that has printed at least once so far has
/// printed at the current instant (or on instant rollover when stalled), it
/// computes an equal-weight rebalance plan via
/// [`rebalance_equal_weight_lot_pool`] using [`india_fee_schedule`], submitting
/// sells before buys.
pub struct EqualWeightLotSipRebalancer {
    instruments: Vec<InstrumentId>,
    lots: Decimal,
    ignore_unaffordable: bool,
    sweep_residual: bool,
    rebalance_after_sip: bool,
    last_close: BTreeMap<InstrumentId, Price>,
    ignored_unaffordable: BTreeSet<InstrumentId>,
    is_first_tranche: bool,
    invest_pending: bool,
    instant: Option<DateTime<Utc>>,
    stalled_at_instant: bool,
    seen_at_instant: BTreeSet<InstrumentId>,
}

impl EqualWeightLotSipRebalancer {
    /// Creates a rebalancer over `instruments` (duplicates removed, order kept)
    /// with default parameters (`lots = 1`, `ignore_unaffordable = false`,
    /// `sweep_residual = true`, `rebalance_after_sip = true`).
    pub fn new(instruments: Vec<InstrumentId>) -> Self {
        let mut unique: Vec<InstrumentId> = Vec::with_capacity(instruments.len());
        for id in instruments {
            if !unique.contains(&id) {
                unique.push(id);
            }
        }
        Self {
            instruments: unique,
            lots: Decimal::ONE,
            ignore_unaffordable: false,
            sweep_residual: true,
            rebalance_after_sip: true,
            last_close: BTreeMap::new(),
            ignored_unaffordable: BTreeSet::new(),
            is_first_tranche: true,
            invest_pending: true,
            instant: None,
            stalled_at_instant: false,
            seen_at_instant: BTreeSet::new(),
        }
    }

    /// Sets the number of lot tranches per SIP event (clamped to `>= 0`).
    pub fn with_lots(mut self, lots: Decimal) -> Self {
        self.lots = lots.max(Decimal::ZERO);
        self
    }

    /// Sets whether unaffordable instruments are pruned on the first tranche.
    pub fn with_ignore_unaffordable(mut self, ignore_unaffordable: bool) -> Self {
        self.ignore_unaffordable = ignore_unaffordable;
        self
    }

    /// Sets whether residual cash is swept one share at a time into the most
    /// underweight instruments.
    pub fn with_sweep_residual(mut self, sweep_residual: bool) -> Self {
        self.sweep_residual = sweep_residual;
        self
    }

    /// Sets whether existing holdings are rebalanced (allowing sells) after a
    /// SIP contribution, or whether only new cash is invested (buy-only).
    pub fn with_rebalance_after_sip(mut self, rebalance_after_sip: bool) -> Self {
        self.rebalance_after_sip = rebalance_after_sip;
        self
    }

    /// Returns the deduplicated universe.
    pub fn instruments(&self) -> &[InstrumentId] {
        &self.instruments
    }

    /// Returns the configured lots per tranche.
    pub fn lots(&self) -> Decimal {
        self.lots
    }

    /// Returns whether unaffordable instruments are pruned on the first tranche.
    pub fn ignore_unaffordable(&self) -> bool {
        self.ignore_unaffordable
    }

    /// Returns whether residual cash is swept into underweight instruments.
    pub fn sweep_residual(&self) -> bool {
        self.sweep_residual
    }

    /// Returns whether existing holdings are rebalanced after SIP contributions.
    pub fn rebalance_after_sip(&self) -> bool {
        self.rebalance_after_sip
    }

    /// Returns `true` when at least one active instrument has printed and none
    /// of the active instruments have an order in flight.
    fn ready(&self, ctx: &dyn StrategyContext) -> bool {
        !self.last_close.is_empty() && !self.last_close.keys().any(|i| ctx.busy(i))
    }

    /// Runs the equal-weight lot pool rebalance against the currently known
    /// prices and submits sells first, then buys.
    fn rebalance(&mut self, ctx: &mut dyn StrategyContext) {
        if self.last_close.is_empty() {
            return;
        }

        let cash = ctx.cash();
        let currency = cash.currency();
        let mut active_prices: BTreeMap<InstrumentId, Price> = self
            .last_close
            .iter()
            .filter(|(id, _)| !self.ignored_unaffordable.contains(*id))
            .map(|(id, p)| (id.clone(), *p))
            .collect();

        if active_prices.is_empty() {
            return;
        }

        if self.is_first_tranche && self.ignore_unaffordable {
            if let Ok((kept, dropped)) =
                prune_unaffordable_first_tranche(&active_prices, cash, Decimal::ZERO)
            {
                for id in dropped {
                    self.ignored_unaffordable.insert(id);
                }
                active_prices = kept;
            }
        }
        self.is_first_tranche = false;

        if active_prices.is_empty() {
            return;
        }

        let mut held: BTreeMap<InstrumentId, Quantity> = BTreeMap::new();
        if self.rebalance_after_sip {
            for id in active_prices.keys() {
                let pos = ctx.position(id);
                if pos > Decimal::ZERO
                    && let Ok(q) = Quantity::try_new(pos)
                {
                    held.insert(id.clone(), q);
                }
            }
        }

        let pool_cash = if cash.amount() > Decimal::ZERO {
            cash
        } else {
            Money::zero(currency)
        };
        if pool_cash.amount() <= Decimal::ZERO && held.is_empty() {
            return;
        }

        let fee_port = india_fee_schedule();
        let config = RebalanceConfig {
            sweep_residual: self.sweep_residual,
            basket_size: None,
        };

        let Ok(plan) = rebalance_equal_weight_lot_pool(
            &active_prices,
            &held,
            pool_cash,
            Decimal::ZERO,
            fee_port.as_ref(),
            &config,
        ) else {
            return;
        };

        // Submit sells first so proceeds / positions are freed before buys.
        if self.rebalance_after_sip {
            for (id, qty) in &plan.sells {
                if qty.value() > Decimal::ZERO {
                    ctx.submit(OrderIntent::market_sell(id.clone(), *qty));
                }
            }
        }

        for (id, qty) in &plan.buys {
            if qty.value() > Decimal::ZERO {
                ctx.submit(OrderIntent::market_buy(id.clone(), *qty));
            }
        }

        let _ = Currency::Inr;
    }
}

impl Strategy for EqualWeightLotSipRebalancer {
    fn name(&self) -> &str {
        "equal_weight_lot_sip"
    }

    fn on_cashflow(
        &mut self,
        _ctx: &mut dyn StrategyContext,
        _event: &CashFlowEvent,
    ) -> Result<()> {
        self.invest_pending = true;
        Ok(())
    }

    fn on_bar(&mut self, ctx: &mut dyn StrategyContext, bar: &Bar) -> Result<()> {
        if self.instant != Some(bar.timestamp) {
            if self.invest_pending && self.stalled_at_instant && self.ready(ctx) {
                self.rebalance(ctx);
                self.invest_pending = false;
            }
            self.instant = Some(bar.timestamp);
            self.seen_at_instant.clear();
            self.stalled_at_instant = false;
        }

        if self.instruments.contains(&bar.instrument) {
            self.last_close.insert(bar.instrument.clone(), bar.close);
            self.seen_at_instant.insert(bar.instrument.clone());
        }

        if self.invest_pending
            && !self.last_close.is_empty()
            && self
                .last_close
                .keys()
                .all(|i| self.seen_at_instant.contains(i))
            && self.ready(ctx)
        {
            self.rebalance(ctx);
            self.invest_pending = false;
        }

        self.stalled_at_instant = self.invest_pending;
        Ok(())
    }
}

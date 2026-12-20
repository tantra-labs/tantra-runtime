//! Equal-weight, buy-only SIP rebalancer reference strategy.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tantra_core::{Bar, CashFlowEvent, InstrumentId, Quantity};

use crate::strategy::Strategy;
use crate::strategy::context::StrategyContext;
use crate::strategy::error::Result;
use crate::strategy::intent::OrderIntent;

/// Equal-weight, buy-only SIP rebalancer.
///
/// Whenever a cash contribution arrives (and once at the start), the next bar
/// in which every universe instrument has a known close triggers a rebalance:
/// the most underweight instruments are bought first, whole lots only, using
/// at most 99% of available cash (1% buffer for charges). Never sells.
///
/// Pricing is per instant (gap 0044 item 4): the rebalance fires on the bar that completes the
/// instant (every universe instrument has printed at the current timestamp). When an
/// instrument has no bar at an instant, the first bar of the next instant closes the incomplete
/// one out and the rebalance uses that instrument's last known close.
pub struct SipRebalancer {
    instruments: Vec<InstrumentId>,
    last_close: BTreeMap<InstrumentId, Decimal>,
    invest_pending: bool,
    instant: Option<DateTime<Utc>>,
    /// A rebalance was pending through (and not completed at) the current instant.
    stalled_at_instant: bool,
    seen_at_instant: BTreeSet<InstrumentId>,
}

impl SipRebalancer {
    /// Creates a rebalancer over `instruments` (duplicates removed, order kept).
    pub fn new(instruments: Vec<InstrumentId>) -> Self {
        let mut unique: Vec<InstrumentId> = Vec::with_capacity(instruments.len());
        for id in instruments {
            if !unique.contains(&id) {
                unique.push(id);
            }
        }
        Self {
            instruments: unique,
            last_close: BTreeMap::new(),
            invest_pending: true,
            instant: None,
            stalled_at_instant: false,
            seen_at_instant: BTreeSet::new(),
        }
    }

    /// Returns the (deduplicated) universe.
    pub fn instruments(&self) -> &[InstrumentId] {
        &self.instruments
    }

    /// Every instrument has a known close and no order in flight.
    fn ready(&self, ctx: &dyn StrategyContext) -> bool {
        self.instruments
            .iter()
            .all(|i| self.last_close.contains_key(i) && !ctx.busy(i))
    }

    fn rebalance(&self, ctx: &mut dyn StrategyContext) {
        let n = Decimal::from(self.instruments.len() as u64);
        if n.is_zero() {
            return;
        }
        let cash = ctx.cash().amount();
        let mut remaining = cash * Decimal::new(99, 2);
        if remaining <= Decimal::ZERO {
            return;
        }

        // (universe index, id, close, held value)
        let mut rows: Vec<(usize, &InstrumentId, Decimal, Decimal)> = Vec::new();
        let mut equity = cash;
        for (idx, id) in self.instruments.iter().enumerate() {
            let Some(close) = self.last_close.get(id).copied() else {
                return;
            };
            let held = ctx.position(id).max(Decimal::ZERO) * close;
            equity += held;
            rows.push((idx, id, close, held));
        }
        let target = equity / n;

        let mut order: Vec<(usize, &InstrumentId, Decimal, Decimal)> = rows
            .into_iter()
            .map(|(idx, id, close, held)| (idx, id, close, target - held))
            .collect();
        order.sort_by(|a, b| b.3.cmp(&a.3).then(a.0.cmp(&b.0)));

        for (_, id, close, shortfall) in order {
            if shortfall <= Decimal::ZERO || close <= Decimal::ZERO {
                continue;
            }
            let lot = ctx
                .instrument(id)
                .map(|m| m.lot_size.value())
                .unwrap_or(Decimal::ONE);
            if lot <= Decimal::ZERO {
                continue;
            }
            let spend = shortfall.min(remaining);
            let lots = (spend / (close * lot)).floor();
            let qty = lots * lot;
            if qty <= Decimal::ZERO {
                continue;
            }
            if let Ok(q) = Quantity::try_new(qty) {
                ctx.submit(OrderIntent::market_buy(id.clone(), q));
                remaining -= qty * close;
            }
        }
    }
}

impl Strategy for SipRebalancer {
    fn name(&self) -> &str {
        "sip_rebalancer"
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
            // The previous instant ended without every instrument printing: rebalance on the
            // known closes now, before this bar's close is recorded.
            if self.invest_pending && self.stalled_at_instant && self.ready(ctx) {
                self.rebalance(ctx);
                self.invest_pending = false;
            }
            self.instant = Some(bar.timestamp);
            self.seen_at_instant.clear();
            self.stalled_at_instant = false;
        }
        if self.instruments.contains(&bar.instrument) {
            self.last_close
                .insert(bar.instrument.clone(), bar.close.value());
            self.seen_at_instant.insert(bar.instrument.clone());
        }
        if self.invest_pending
            && self
                .instruments
                .iter()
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

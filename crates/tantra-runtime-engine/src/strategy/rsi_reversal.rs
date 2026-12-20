//! RSI mean-reversion strategy.

use rust_decimal::Decimal;
use tantra_core::{Bar, InstrumentId, Quantity};
use tantra_market_compute::indicators::{Indicator, Rsi};

use crate::strategy::Strategy;
use crate::strategy::context::StrategyContext;
use crate::strategy::error::Result;
use crate::strategy::intent::OrderIntent;

/// Where the strategy believes it sits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Flat,
    Long,
    Short,
}

/// Buys when RSI drops below the oversold threshold, sells when it rises
/// above the overbought threshold.
///
/// The strategy tracks its own assumed side so it doesn't emit duplicate
/// signals while RSI remains in the extreme zone.
///
/// ```
/// use tantra_runtime_engine::strategy::{RsiReversal, Strategy};
/// use tantra_core::{Exchange, InstrumentId, Quantity};
///
/// let strategy = RsiReversal::new(
///     InstrumentId::try_new(Exchange::Nse, "NIFTY50").unwrap(),
///     14, 30.0, 70.0, Quantity::from_u64(75),
/// );
/// assert_eq!(strategy.name(), "rsi_reversal");
/// ```
pub struct RsiReversal {
    instrument_id: InstrumentId,
    rsi: Rsi,
    oversold: Decimal,
    overbought: Decimal,
    quantity: Quantity,
    side: Side,
}

impl RsiReversal {
    /// Creates an RSI reversal strategy.
    ///
    /// # Panics
    ///
    /// Panics if `period` is zero, either threshold is non-finite, or
    /// thresholds are out of order.
    pub fn new(
        instrument_id: InstrumentId,
        period: usize,
        oversold: f64,
        overbought: f64,
        quantity: Quantity,
    ) -> Self {
        assert!(period > 0, "RSI period must be positive");
        assert!(oversold < overbought, "oversold must be below overbought");
        let oversold = Decimal::try_from(oversold).expect("oversold threshold must be finite");
        let overbought =
            Decimal::try_from(overbought).expect("overbought threshold must be finite");
        Self {
            instrument_id,
            rsi: Rsi::new(period),
            oversold,
            overbought,
            quantity,
            side: Side::Flat,
        }
    }

    /// Returns the RSI period.
    pub fn period(&self) -> usize {
        self.rsi.period()
    }
}

impl Strategy for RsiReversal {
    fn name(&self) -> &str {
        "rsi_reversal"
    }

    fn on_bar(&mut self, ctx: &mut dyn StrategyContext, bar: &Bar) -> Result<()> {
        let Some(v) = self.rsi.update(bar.close.value()) else {
            return Ok(());
        };

        if v < self.oversold && self.side != Side::Long {
            ctx.submit(OrderIntent::market_buy(
                self.instrument_id.clone(),
                self.quantity,
            ));
            self.side = Side::Long;
        } else if v > self.overbought && self.side != Side::Short {
            ctx.submit(OrderIntent::market_sell(
                self.instrument_id.clone(),
                self.quantity,
            ));
            self.side = Side::Short;
        }
        Ok(())
    }
}

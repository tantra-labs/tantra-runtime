//! L2 Order book depth simulation and matching engine.

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use std::collections::BTreeMap;
use tantra_core::{DepthLevel, OrderSide, Price};

/// Order book level with price and accumulated quantity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderBookLevel {
    pub price: Price,
    /// Accumulated quantity at this price level (positive for bids, negative for asks)
    pub qty: i64,
}

/// Order book side (bids/asks).
#[derive(Debug, Clone)]
pub struct OrderBookSide {
    /// Price levels sorted by price priority
    levels: BTreeMap<Price, i64>, // price -> accumulated qty
    /// Best (top) price level
    best_price: Option<Price>,
    /// Whether this is bids (true) or asks (false)
    is_bids: bool,
}

impl OrderBookSide {
    /// Create a new order book side.
    pub fn new(is_bids: bool) -> Self {
        Self {
            levels: BTreeMap::new(),
            best_price: None,
            is_bids,
        }
    }

    /// Clear all levels on this side of the book.
    pub fn clear(&mut self) {
        self.levels.clear();
        self.best_price = None;
    }

    /// Add an order to the book.
    pub fn add_order(&mut self, price: Price, quantity: i64) {
        if quantity <= 0 {
            return;
        }
        let qty = self.levels.entry(price).or_insert(0);
        *qty += quantity;
        // Remove level if quantity becomes zero
        if *qty <= 0 {
            self.levels.remove(&price);
        }
        self.refresh_best_price();
    }

    /// Remove an order from the book.
    pub fn remove_order(&mut self, price: Price, quantity: i64) {
        if let Some(qty) = self.levels.get_mut(&price) {
            *qty -= quantity;
            if *qty <= 0 {
                self.levels.remove(&price);
            }
        }
        self.refresh_best_price();
    }

    fn refresh_best_price(&mut self) {
        if self.levels.is_empty() {
            self.best_price = None;
        } else if self.is_bids {
            // For bids, best is highest price
            self.best_price = self.levels.keys().last().cloned();
        } else {
            // For asks, best is lowest price
            self.best_price = self.levels.keys().next().cloned();
        }
    }

    /// Get best price (highest for bids, lowest for asks).
    pub fn best_price(&self) -> Option<Price> {
        self.best_price
    }

    /// Get total quantity at best price.
    pub fn best_quantity(&self) -> i64 {
        self.levels
            .get(&self.best_price.unwrap_or(Price::ZERO))
            .copied()
            .unwrap_or(0)
    }

    /// Get total depth at price level.
    pub fn depth_at(&self, price: Price) -> i64 {
        self.levels.get(&price).copied().unwrap_or(0)
    }

    /// Get total depth across all levels on this side.
    pub fn total_depth(&self) -> i64 {
        self.levels.values().copied().sum()
    }

    /// Check if book is empty.
    pub fn is_empty(&self) -> bool {
        self.levels.is_empty()
    }

    /// Get all price levels.
    pub fn levels(&self) -> &BTreeMap<Price, i64> {
        &self.levels
    }
}

/// L2 Order book matching engine for market simulation.
///
/// Matches incoming orders against resting depth using price-time priority.
/// Supports market orders, limit orders with price improvement, and adverse
/// slippage modeling for realistic execution simulation.
pub struct OrderBook {
    /// Bid side (buy orders)
    bids: OrderBookSide,
    /// Ask side (sell orders)
    asks: OrderBookSide,
    /// Latency model: microseconds to simulate order propagation delay.
    // plan 0005 D4 / T14.8: the engine now drives `tantra-exec-paper` for L2
    // matching, so this field is only read by `ready_ts` (kept for the E9
    // book-parity surface); the engine computes latency itself.
    #[allow(dead_code)]
    latency_us: u64,
    /// Volume participation cap: max percentage of average daily volume
    participation_cap: Decimal,
    /// Average daily volume for the instrument this book represents, used
    /// together with `participation_cap` to clamp a single order's size.
    /// Zero means uncapped (no average daily volume known yet).
    avg_daily_volume: i64,
}

impl OrderBook {
    /// Create a new L2 order book.
    pub fn new(latency_us: u64, participation_cap: Decimal) -> Self {
        Self {
            bids: OrderBookSide::new(true),
            asks: OrderBookSide::new(false),
            latency_us,
            participation_cap,
            avg_daily_volume: 0,
        }
    }

    /// Sets the average daily volume used by the participation cap. The
    /// backtest engine calls this as it processes bars, since a bar's
    /// traded volume is the simulation's only observable proxy for ADV.
    // plan 0005 D4 / T14.8: the engine now drives `tantra-exec-paper`, whose
    // book sets ADV itself; kept here only for the E9 book-parity surface.
    #[allow(dead_code)]
    pub(crate) fn set_avg_daily_volume(&mut self, avg_daily_volume: i64) {
        self.avg_daily_volume = avg_daily_volume;
    }

    /// Bid side reference.
    pub fn bids(&self) -> &OrderBookSide {
        &self.bids
    }

    /// Ask side reference.
    pub fn asks(&self) -> &OrderBookSide {
        &self.asks
    }

    /// Add liquidity specifically to the bid side.
    pub fn add_bid(&mut self, price: Price, quantity: i64) {
        self.bids.add_order(price, quantity);
    }

    /// Add liquidity specifically to the ask side.
    pub fn add_ask(&mut self, price: Price, quantity: i64) {
        self.asks.add_order(price, quantity);
    }

    /// Replace the book's bid and ask depth ladders with an L2 snapshot.
    pub fn set_depth(&mut self, bids: &[DepthLevel], asks: &[DepthLevel]) {
        self.bids.clear();
        self.asks.clear();
        for level in bids {
            let qty = level.quantity.value().to_i64().unwrap_or(0);
            if qty > 0 {
                self.bids.add_order(level.price, qty);
            }
        }
        for level in asks {
            let qty = level.quantity.value().to_i64().unwrap_or(0);
            if qty > 0 {
                self.asks.add_order(level.price, qty);
            }
        }
    }

    /// Best resting depth on the book side that an incoming `side` order matches against.
    pub fn best_contra_depth(&self, side: OrderSide) -> i64 {
        match side {
            OrderSide::Buy => self.asks.best_quantity(),
            OrderSide::Sell => self.bids.best_quantity(),
        }
    }

    /// Price levels on the book side that an incoming `side` order matches against.
    pub fn contra_levels(&self, side: OrderSide) -> &BTreeMap<Price, i64> {
        match side {
            OrderSide::Buy => self.asks.levels(),
            OrderSide::Sell => self.bids.levels(),
        }
    }

    /// Clamps `order_qty` to the volume participation cap (half of
    /// `avg_daily_volume * participation_cap`, per `check_participation_cap`),
    /// given this book's current `avg_daily_volume`. Returns `order_qty`
    /// unchanged when it already respects the cap or no ADV is known yet.
    fn clamp_to_participation_cap(&self, order_qty: i64) -> i64 {
        if self.check_participation_cap(order_qty, self.avg_daily_volume) {
            return order_qty;
        }
        let cap =
            (Decimal::from(self.avg_daily_volume) * self.participation_cap) / Decimal::from(2);
        cap.max(Decimal::ZERO)
            .to_i64()
            .unwrap_or(0)
            .min(order_qty.abs())
    }

    /// Execute a market order against the order book.
    ///
    /// The requested `quantity` is first clamped to the volume participation
    /// cap: any amount above the cap is never matched against the book and
    /// is reported back as part of `remaining_quantity` (a market order is
    /// partially filled up to the cap rather than rejected outright).
    ///
    /// Returns: (filled_quantity, vwap_fill_price, remaining_quantity, worst_price_encountered)
    pub fn execute_market_order(
        &mut self,
        side: OrderSide,
        quantity: i64,
    ) -> (i64, Price, i64, Option<Price>) {
        let allowed = self.clamp_to_participation_cap(quantity);
        let capped_excess = quantity - allowed;
        let (filled_qty, filled_price, remaining, worst_price) = match side {
            OrderSide::Buy => self._buy_market(allowed),
            OrderSide::Sell => self._sell_market(allowed),
        };
        (
            filled_qty,
            filled_price,
            remaining + capped_excess,
            worst_price,
        )
    }

    /// Execute a limit order against the order book.
    ///
    /// Same participation-cap clamping as [`Self::execute_market_order`].
    ///
    /// Returns: (filled_quantity, vwap_fill_price, remaining_quantity)
    pub fn execute_limit_order(
        &mut self,
        side: OrderSide,
        quantity: i64,
        limit_price: Price,
    ) -> (i64, Price, i64) {
        let allowed = self.clamp_to_participation_cap(quantity);
        let capped_excess = quantity - allowed;
        let (filled, price, remaining) = match side {
            OrderSide::Buy => self._buy_limit(allowed, limit_price),
            OrderSide::Sell => self._sell_limit(allowed, limit_price),
        };
        (filled, price, remaining + capped_excess)
    }

    /// Get current best bid and ask prices.
    pub fn get_spread(&self) -> (Option<Price>, Option<Price>) {
        (self.bids.best_price(), self.asks.best_price())
    }

    /// Get current mid-price (average of best bid and ask).
    pub fn get_mid_price(&self) -> Option<Price> {
        let (bid, ask) = self.get_spread();
        match (bid, ask) {
            (Some(b), Some(a)) => {
                let mid = tantra_market_store::wire::midpoint(b.value(), a.value());
                Price::try_new(mid).ok()
            }
            _ => None,
        }
    }

    /// Add synthetic depth at a price level.
    ///
    /// A tick/bar feed carries no bid/ask side information for the volume
    /// it reports, so this adds the same depth to both sides — a simple
    /// approximation of resting liquidity derived from traded volume.
    pub fn add_order(&mut self, price: Price, quantity: i64) {
        self.bids.add_order(price, quantity);
        self.asks.add_order(price, quantity);
    }

    /// Total depth (bid + ask) resting at a price level.
    pub fn depth_at(&self, price: Price) -> i64 {
        self.bids.depth_at(price) + self.asks.depth_at(price)
    }

    /// The timestamp at which an order submitted at `submit_ts` becomes
    /// ready to execute, given this book's configured latency. Pure
    /// arithmetic on the caller-supplied timestamp — no clock is read here,
    /// so replaying the same events always yields the same `ready_ts`
    /// (`AGENTS.md` §2.5).
    // plan 0005 D4 / T14.8: the engine now computes L2 latency itself (the
    // exchange is built plain); kept here only for the E9 book-parity surface.
    #[allow(dead_code)]
    pub(crate) fn ready_ts(&self, submit_ts: DateTime<Utc>) -> DateTime<Utc> {
        submit_ts + Duration::microseconds(self.latency_us as i64)
    }

    /// Check if order respects volume participation cap.
    fn check_participation_cap(&self, order_qty: i64, avg_daily_volume: i64) -> bool {
        if avg_daily_volume == 0 {
            return true;
        }
        let cap = (Decimal::from(avg_daily_volume) * self.participation_cap) / Decimal::from(2); // half on each side
        let abs_qty = Decimal::from(order_qty.abs());
        abs_qty <= cap
    }

    // ---------- Internal match methods ----------

    fn _buy_market(&mut self, quantity: i64) -> (i64, Price, i64, Option<Price>) {
        let mut filled = 0i64;
        let mut remaining = quantity;
        let mut total_notional = Decimal::ZERO;
        let mut worst_price: Option<Price> = None;
        let mut worst_price_val: Decimal = Decimal::ZERO;

        while remaining > 0 && !self.asks.is_empty() {
            let ask_price = self.asks.best_price().unwrap();
            let available = self.asks.best_quantity();

            let take = std::cmp::min(remaining, available);
            filled += take;
            remaining -= take;
            total_notional += ask_price.value() * Decimal::from(take);

            // Track worst (highest) price paid
            if worst_price.is_none() || ask_price.value() > worst_price_val {
                worst_price = Some(ask_price);
                worst_price_val = ask_price.value();
            }

            // Remove or reduce level
            self.asks.remove_order(ask_price, take);
        }

        let fill_price = if filled > 0 {
            Price::try_new(
                (total_notional / Decimal::from(filled))
                    .round_dp(4)
                    .max(Decimal::ZERO),
            )
            .expect("non-negative price")
        } else {
            Price::ZERO
        };
        (filled, fill_price, remaining, worst_price)
    }

    fn _sell_market(&mut self, quantity: i64) -> (i64, Price, i64, Option<Price>) {
        let mut filled = 0i64;
        let mut remaining = quantity;
        let mut total_notional = Decimal::ZERO;
        let mut worst_price: Option<Price> = None;
        let mut worst_price_val: Decimal = Decimal::MAX;

        while remaining > 0 && !self.bids.is_empty() {
            let bid_price = self.bids.best_price().unwrap();
            let available = self.bids.best_quantity();

            let take = std::cmp::min(remaining, available);
            filled += take;
            remaining -= take;
            total_notional += bid_price.value() * Decimal::from(take);

            // Track worst (lowest) price received
            if worst_price.is_none() || bid_price.value() < worst_price_val {
                worst_price = Some(bid_price);
                worst_price_val = bid_price.value();
            }

            self.bids.remove_order(bid_price, take);
        }

        let fill_price = if filled > 0 {
            Price::try_new(
                (total_notional / Decimal::from(filled))
                    .round_dp(4)
                    .max(Decimal::ZERO),
            )
            .expect("non-negative price")
        } else {
            Price::ZERO
        };
        (filled, fill_price, remaining, worst_price)
    }

    fn _buy_limit(&mut self, quantity: i64, limit_price: Price) -> (i64, Price, i64) {
        let mut filled = 0i64;
        let mut remaining = quantity;
        let mut total_notional = Decimal::ZERO;

        // Limit buy can only fill at ask prices <= limit_price
        while remaining > 0 && !self.asks.is_empty() {
            let ask_price = self.asks.best_price().unwrap();

            if ask_price.value() > limit_price.value() {
                break; // Above limit, cannot fill
            }

            let take = std::cmp::min(remaining, self.asks.best_quantity());
            filled += take;
            remaining -= take;
            total_notional += ask_price.value() * Decimal::from(take);
            self.asks.remove_order(ask_price, take);
        }

        let fill_price = if filled > 0 {
            Price::try_new(
                (total_notional / Decimal::from(filled))
                    .round_dp(4)
                    .max(Decimal::ZERO),
            )
            .expect("non-negative price")
        } else {
            Price::ZERO
        };

        (filled, fill_price, remaining)
    }

    fn _sell_limit(&mut self, quantity: i64, limit_price: Price) -> (i64, Price, i64) {
        let mut filled = 0i64;
        let mut remaining = quantity;
        let mut total_notional = Decimal::ZERO;

        // Limit sell can only fill at bid prices >= limit_price
        while remaining > 0 && !self.bids.is_empty() {
            let bid_price = self.bids.best_price().unwrap();

            if bid_price.value() < limit_price.value() {
                break; // Below limit, cannot fill
            }

            let take = std::cmp::min(remaining, self.bids.best_quantity());
            filled += take;
            remaining -= take;
            total_notional += bid_price.value() * Decimal::from(take);
            self.bids.remove_order(bid_price, take);
        }

        let fill_price = if filled > 0 {
            Price::try_new(
                (total_notional / Decimal::from(filled))
                    .round_dp(4)
                    .max(Decimal::ZERO),
            )
            .expect("non-negative price")
        } else {
            Price::ZERO
        };

        (filled, fill_price, remaining)
    }
}

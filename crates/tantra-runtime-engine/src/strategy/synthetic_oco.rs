//! Synthetic one-cancels-other (OCO) bracket emulation over exec's
//! [`BracketTracker`].
//!
//! Until a broker/OMS natively hosts bracket orders, the runtime drives a
//! [`TradePlan`] as a *synthetic bracket*: the entry order is submitted, and on
//! its fill a resting stop child plus one limit child per target leg are armed
//! as independent broker orders. The driver (`SyntheticOco`) is the OCO
//! coordinator: it decides stop-vs-target fills conservatively (stop first),
//! cancels the resting stop sibling when a target leg fills, cancels all
//! remaining target siblings when the stop triggers, and trails the stop
//! through cancel+resubmit with a deterministic client order id.
//!
//! # Honesty
//!
//! This is a *synthetic* bracket: the real wire transport still cannot express
//! a native BO/CO bracket, so the emulation exists until `tantra-exec` gap 0003
//! / `tantra-ledger` gap 0012 native bracket support lands (see
//! `tantra-exec/docs/gaps/0003-bracket-order-slt-sl-execution.md` and the
//! closed record in `tantra-exec/docs/gaps/README.md`). Every fill decision is
//! made here deterministically, `Decimal`-only, with timestamps injected — zero
//! I/O, zero clock reads — and every lifecycle transition journals a
//! [`BracketEvent`] through the underlying pure state machine.
//!
//! # Determinism
//!
//! The bracket id (`BRK-<seed>`) keys every leg's *client* order id: the entry
//! leg, the `#stop` child, and the `#target{i}` children are derived with a
//! SHA-256 v4-style UUID so a replay with the same seed produces byte-identical
//! broker order sequences (the paper venue mints sequential broker ids for the
//! same submission sequence).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use tantra_core::uuid::Uuid;
use tantra_core::{OrderRequest, OrderSide, OrderType, Price, Quantity};
use tantra_exec_core::bracket::{
    BracketError, BracketEvent, BracketOrderSpec, BracketTracker, stop_client_order_id,
};
use tantra_ledger::oms::TradeSnapshot;
use tantra_research::{PlannedTarget, TradePlan};

use crate::strategy::dispatch::BrokerAdapter;

/// Default SEBI algo id stamped on entry orders built from a plan. The
/// [`crate::strategy::dispatch::Dispatcher::dispatch_bracket`] path overrides this with
/// the dispatcher's registered algo id before the pre-trade gate.
pub const SYNTHETIC_OCO_ALGO_ID: &str = "SYNTHETIC_OCO";

/// A broker-visible action the driver wants the OCO emulation to reflect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OcoAction {
    /// The resting stop triggered and the runner filled.
    StopTriggered {
        /// Price at which the stop filled.
        price: Price,
        /// Quantity filled by the stop.
        qty: Quantity,
    },
    /// The bracket has no live stop at the broker: re-arming after a partial
    /// target fill failed, or a missing stop could not be armed. The open
    /// quantity is unprotected until a later bar, trail or reconcile arms one.
    StopUnprotected {
        /// Why no stop rests (the broker's message, or the queued cancel).
        reason: String,
    },
    /// A target ladder leg filled (partial exit).
    TargetFilled {
        /// Limit fill price of the leg.
        price: Price,
        /// Quantity exited at this leg.
        qty: Quantity,
        /// Human-readable leg reason (`"target 1 at 1R"`, ...).
        reason: String,
    },
}

/// Failure of the synthetic-OCO driver outside the trail path.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OcoError {
    /// The spec or the bracket state machine refused the operation.
    #[error("{0}")]
    Bracket(String),
    /// The entry order was already submitted.
    #[error("bracket entry already submitted")]
    AlreadySubmitted,
    /// A broker call failed at the named step.
    #[error("{step} failed: {message}")]
    Broker {
        /// The step that failed (`"entry submission"`, `"stop child submission"`, ...).
        step: &'static str,
        /// The broker's message.
        message: String,
    },
    /// The venue could not list its open orders, so nothing was reconciled.
    #[error("open orders unavailable: {0}")]
    OpenOrdersUnavailable(String),
    /// The stop replacement counter would overflow.
    #[error("stop version counter exhausted")]
    VersionExhausted,
    /// The current stop vanished from the venue (it may have filled); no new
    /// stop is armed until [`SyntheticOco::resolve_missing_stop`] is called.
    #[error("stop missing at the venue; resolve it first")]
    StopMissing,
    /// [`SyntheticOco::resolve_missing_stop`] was called with no missing stop.
    #[error("no missing stop to resolve")]
    NoMissingStop,
}

/// What [`SyntheticOco::reconcile`] changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReconcileReport {
    /// Queued stale stop ids removed (gone from the venue, or cancelled now).
    pub dropped_stale: usize,
    /// Resting stops of this bracket, other than the current one, cancelled.
    pub cancelled_orphans: usize,
    /// A stop was armed or adopted (none rested although the bracket is open).
    pub rearmed: bool,
    /// The current stop vanished from the venue and may have filled; it was
    /// not re-armed. Call [`SyntheticOco::resolve_missing_stop`].
    pub stop_missing: bool,
}

/// Deterministic client correlation id for a bracket leg.
///
/// Mirrors exec's `{bracket_id}#stop` string convention (see
/// [`stop_client_order_id`]) but fits the `Uuid` slot of
/// [`OrderRequest::client_order_id`]: `sha256("{bracket_id}#{leg}")` truncated
/// to a v4-style 128-bit UUID. Identical seeds/plans produce byte-identical
/// client ids, so journal replays and seeded backtests reproduce the exact
/// order stream.
pub fn child_client_id(bracket_id: &str, leg: &str) -> Uuid {
    let mut hasher = Sha256::new();
    hasher.update(bracket_id.as_bytes());
    hasher.update(b"#");
    hasher.update(leg.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

/// The entry leg's deterministic client order id for a bracket.
pub fn entry_client_id(bracket_id: &str) -> Uuid {
    child_client_id(bracket_id, "entry")
}

/// Build the entry [`OrderRequest`] of a bracket from a completed plan.
///
/// The order type is pinned deterministically: every [`TradePlan`] carries a
/// conservative entry reference price, so the entry rests as a
/// [`OrderType::Limit`] at `plan.entry`. A plan whose author wants a market
/// entry must override `spec.entry.order_type` to [`OrderType::Market`] after
/// [`plan_to_spec`] — the plan itself does not record the entry rule, so the
/// translation is deliberately conservative (never chases price).
///
/// Side and quantity come straight from the plan; the SEBI algo id defaults to
/// [`SYNTHETIC_OCO_ALGO_ID`] (the dispatch path re-stamps the dispatcher's
/// registered algo id).
pub fn plan_to_entry_request(plan: &TradePlan, client_order_id: Uuid) -> OrderRequest {
    // A `TradePlan` carries no product: Delivery from `with_id` (core plan 0009).
    OrderRequest::with_id(
        client_order_id,
        plan.instrument.clone(),
        plan.side,
        OrderType::Limit(plan.entry),
        plan.quantity,
        SYNTHETIC_OCO_ALGO_ID,
    )
}

/// Deterministic client order id derived from a plan.
///
/// SHA-256 over the plan's canonical wire form, truncated to a v4-style UUID —
/// identical plans produce identical entry client ids, so a replay is
/// byte-identical with no externally supplied seed.
pub fn plan_client_order_id(plan: &TradePlan) -> Uuid {
    let bytes = serde_json::to_vec(plan).unwrap_or_default();
    let digest = Sha256::digest(&bytes);
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(out)
}

/// Translate a completed [`TradePlan`] into a [`BracketOrderSpec`].
///
/// The entry order is built via [`plan_to_entry_request`] with the plan-derived
/// deterministic client order id ([`plan_client_order_id`]), the initial stop
/// and target ladder pass through, and the trailing rule is lifted from
/// `plan.trail` (`TrailRule::Off` maps to `None`).
///
/// # Errors
/// Returns [`OcoError::Bracket`] when the spec fails the bracket contract (a
/// stop on the wrong side of the entry price, or a target ladder exceeding the
/// entry quantity).
pub fn plan_to_spec(plan: &TradePlan) -> Result<BracketOrderSpec, OcoError> {
    plan_to_spec_with_id(plan, plan_client_order_id(plan))
}

/// [`plan_to_spec`] with an explicit, caller-supplied entry client order id.
///
/// Use this when the bracket is keyed by an external seed/uuid so replay is
/// byte-identical across runs (journal replays, seeded backtests).
///
/// # Errors
/// Returns [`OcoError::Bracket`] when the spec fails the bracket contract.
pub fn plan_to_spec_with_id(
    plan: &TradePlan,
    client_order_id: Uuid,
) -> Result<BracketOrderSpec, OcoError> {
    let entry = plan_to_entry_request(plan, client_order_id);
    let trail = match plan.trail.rule {
        tantra_research::TrailRule::Off => None,
        ref rule => Some(rule.clone()),
    };
    BracketOrderSpec::new(entry, plan.initial_stop, plan.targets.clone(), trail)
        .map_err(|e| OcoError::Bracket(e.to_string()))
}

/// A bracket's deterministic client order id for the `#stop` leg.
///
/// The stop child is idempotent across trail/cancel+resubmit cycles: its
/// client order id derives only from the bracket id, never a fresh UUID, so a
/// broker reject + retry cannot double-submit the stop (exec convention,
/// [`stop_client_order_id`]).
pub fn stop_leg_client_id(bracket_id: &str) -> Uuid {
    child_client_id(bracket_id, "stop")
}

/// The stop leg's client order id for trail generation `version`.
///
/// Version 0 is the initial stop ([`stop_leg_client_id`]). Each trail submits
/// the replacement stop under the next version (`#stop.{n}`) *before* the old
/// stop is cancelled, so a broker that dedups on `client_order_id` accepts the
/// replacement and a resting stop exists at every instant.
pub fn stop_leg_client_id_versioned(bracket_id: &str, version: u32) -> Uuid {
    if version == 0 {
        stop_leg_client_id(bracket_id)
    } else {
        child_client_id(bracket_id, &format!("stop.{version}"))
    }
}

/// Failure of [`SyntheticOco::trail_stop`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TrailError {
    /// The bracket refused the move (widening, closed, unfilled).
    #[error("{0}")]
    Bracket(String),
    /// Submitting the replacement stop failed; the old stop still rests and
    /// the tracker is unchanged.
    #[error("stop child resubmission failed: {0}")]
    ReplacementRejected(String),
    /// The replacement stop rests and the tracker advanced, but cancelling the
    /// superseded stop failed; the old order id is queued for retry (resumed on
    /// the next trail or bar) and must be reconciled against the broker.
    #[error("stop sibling cancel failed (retry queued): {0}")]
    StaleCancelPending(String),
    /// The stop replacement counter would overflow; no further trails possible.
    #[error("stop version counter exhausted")]
    VersionExhausted,
}

/// A target leg's deterministic client order id.
pub fn target_leg_client_id(bracket_id: &str, index: usize) -> Uuid {
    child_client_id(bracket_id, &format!("target{index}"))
}

/// Wraps an exec [`BracketTracker`] plus the broker-order bookkeeping the OCO
/// emulation needs: the entry broker order id, the resting stop broker order
/// id, and the per-target broker order ids, all keyed deterministically.
///
/// This is the read surface ("bracket view"): open quantity, resting stop,
/// closed flag, the journaled events, and the order-id map. The state machine
/// itself stays pure — every transition is driven through
/// [`crate::strategy::dispatch::BrokerAdapter`] by [`SyntheticOco`].
#[derive(Debug, Clone)]
pub struct SyntheticBracket {
    /// The pure bracket lifecycle state machine.
    tracker: BracketTracker,
    /// The validated bracket spec (entry order, stop, target ladder).
    spec: BracketOrderSpec,
    /// Deterministic bracket id (`BRK-<seed>`), keying every leg's client id.
    bracket_id: String,
    /// Broker order id of the submitted entry, once submitted.
    entry_broker_id: Option<String>,
    /// Broker order id of the resting stop child, while it rests.
    stop_broker_id: Option<String>,
    /// Broker order ids of the target children, parallel to `spec.targets`
    /// (filled/cancelled legs become `None`).
    target_broker_ids: Vec<Option<String>>,
    /// Last stop generation used (client id `#stop.{n}`; 0 = initial). A failed
    /// submit uses its number up too, because the venue may hold that order.
    stop_version: u32,
    /// Generation of a stop whose submit failed while no other stop rested: the
    /// venue may hold it although its ack was lost.
    unconfirmed_stop: Option<u32>,
    /// Superseded stops and dropped target legs whose cancel failed and must
    /// be retried.
    stale_order_ids: Vec<String>,
    /// The current stop vanished from the venue and may have filled while the
    /// process was down; nothing is armed until it is resolved.
    stop_missing: bool,
    /// Cancel retries of superseded stops that failed (monotone counter).
    stale_cancel_failures: u64,
}

impl SyntheticBracket {
    /// Open a synthetic bracket for a validated spec.
    ///
    /// # Errors
    /// Returns [`BracketError`] when the spec fails validation (stop on the
    /// wrong side of the entry, malformed target ladder).
    pub fn new(
        spec: BracketOrderSpec,
        bracket_id: impl Into<String>,
        now: DateTime<Utc>,
    ) -> Result<Self, BracketError> {
        let bracket_id = bracket_id.into();
        let target_broker_ids = vec![None; spec.targets.len()];
        let tracker = BracketTracker::new(spec.clone(), now)?;
        Ok(Self {
            tracker,
            spec,
            bracket_id,
            entry_broker_id: None,
            stop_broker_id: None,
            target_broker_ids,
            stop_version: 0,
            stale_order_ids: Vec::new(),
            stale_cancel_failures: 0,
            unconfirmed_stop: None,
            stop_missing: false,
        })
    }

    /// The deterministic bracket id (`BRK-<seed>`).
    pub fn bracket_id(&self) -> &str {
        &self.bracket_id
    }

    /// Quantity still open (not yet exited).
    pub fn open_qty(&self) -> Quantity {
        self.tracker.open_qty()
    }

    /// The current resting stop price.
    pub fn resting_stop(&self) -> Price {
        self.tracker.resting_stop()
    }

    /// Whether the bracket has closed.
    pub fn is_closed(&self) -> bool {
        self.tracker.is_closed()
    }

    /// The journaled lifecycle events, in order (forwarded).
    pub fn events(&self) -> &[BracketEvent] {
        self.tracker.events()
    }

    /// The validated bracket spec this bracket was opened from.
    pub fn spec(&self) -> &BracketOrderSpec {
        &self.spec
    }

    /// Broker order id of the submitted entry, if submitted.
    pub fn entry_broker_id(&self) -> Option<&str> {
        self.entry_broker_id.as_deref()
    }

    /// Broker order id of the resting stop child, while it rests.
    pub fn stop_broker_id(&self) -> Option<&str> {
        self.stop_broker_id.as_deref()
    }

    /// Superseded stop orders whose cancel failed and is queued for retry.
    pub fn stale_cancel_failures(&self) -> u64 {
        self.stale_cancel_failures
    }

    /// Superseded stops and dropped target legs whose cancel failed.
    pub fn stale_order_ids(&self) -> &[String] {
        &self.stale_order_ids
    }

    /// Whether the current stop vanished from the venue and awaits
    /// [`SyntheticOco::resolve_missing_stop`].
    pub fn stop_missing(&self) -> bool {
        self.stop_missing
    }

    /// Trail generation of the resting stop (0 = initial stop).
    pub fn stop_version(&self) -> u32 {
        self.stop_version
    }

    /// Broker order ids of the target children, parallel to the spec's target
    /// ladder (filled/cancelled legs are `None`).
    pub fn target_broker_ids(&self) -> &[Option<String>] {
        &self.target_broker_ids
    }

    /// The exec-style deterministic stop-leg string id (`{bracket}#stop`).
    pub fn stop_client_order_id(&self) -> String {
        stop_client_order_id(&self.bracket_id)
    }

    /// Target legs not yet filled, in ladder order (forwarded).
    pub fn remaining_targets(&self) -> &[PlannedTarget] {
        self.tracker.remaining_targets()
    }

    /// Target legs already filled, in fill order (forwarded).
    pub fn filled_targets(&self) -> &[PlannedTarget] {
        self.tracker.filled_targets()
    }
}

/// The synthetic-OCO driver: coordinates a [`BracketTracker`] against a broker
/// [`BrokerAdapter`] boundary.
///
/// Owns the bracket plus the realized P&L accumulator; drives the entry
/// submission, the child-order arming, the conservative bar-by-bar stop-vs-
/// target decisions, and the OCO sibling cancellations. Zero I/O and zero clock
/// reads: every timestamp is injected by the caller.
pub struct SyntheticOco<'a> {
    /// The bracket state plus broker-order bookkeeping.
    bracket: SyntheticBracket,
    /// The synchronous simulation broker port (`submit`/`cancel`).
    broker: &'a dyn BrokerAdapter,
    /// The entry fill (price, qty), once filled — anchors P&L math.
    entry_fill: Option<(Price, Quantity)>,
    /// Accumulated realized P&L over closed exits, exact `Decimal`.
    realized_pnl: Decimal,
}

impl<'a> std::fmt::Debug for SyntheticOco<'a> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyntheticOco")
            .field("bracket", &self.bracket)
            .field("realized_pnl", &self.realized_pnl)
            .finish()
    }
}

impl<'a> SyntheticOco<'a> {
    /// Construct a synthetic-OCO driver for a validated spec.
    ///
    /// `seed` keys the bracket id (`BRK-<seed>`), which derives every leg's
    /// deterministic client order id — same seed, same spec, same clock ⇒
    /// byte-identical order stream.
    ///
    /// # Errors
    /// Returns [`OcoError::Bracket`] when the spec fails the bracket contract
    /// (propagated from [`BracketTracker::new`]).
    pub fn new(
        spec: BracketOrderSpec,
        broker: &'a dyn BrokerAdapter,
        seed: u128,
        now: DateTime<Utc>,
    ) -> Result<Self, OcoError> {
        let bracket_id = format!("BRK-{seed:032x}");
        let bracket = SyntheticBracket::new(spec, bracket_id, now)
            .map_err(|e| OcoError::Bracket(e.to_string()))?;
        Ok(Self {
            bracket,
            broker,
            entry_fill: None,
            realized_pnl: Decimal::ZERO,
        })
    }

    /// Construct a driver wrapping an already-open [`SyntheticBracket`].
    ///
    /// Useful when the bracket id is owned by the caller (e.g. restored from a
    /// persisted session).
    pub fn from_bracket(bracket: SyntheticBracket, broker: &'a dyn BrokerAdapter) -> Self {
        Self {
            bracket,
            broker,
            entry_fill: None,
            realized_pnl: Decimal::ZERO,
        }
    }

    /// The wrapped bracket state (read surface).
    pub fn bracket(&self) -> &SyntheticBracket {
        &self.bracket
    }

    /// Mutate the wrapped bracket state (mainly for the dispatcher to recover
    /// the bracket after submission).
    pub fn bracket_mut(&mut self) -> &mut SyntheticBracket {
        &mut self.bracket
    }

    /// Whether the bracket has closed.
    pub fn is_closed(&self) -> bool {
        self.bracket.is_closed()
    }

    /// Quantity still open (not yet exited).
    pub fn open_qty(&self) -> Quantity {
        self.bracket.open_qty()
    }

    /// The current resting stop price.
    pub fn resting_stop(&self) -> Price {
        self.bracket.resting_stop()
    }

    /// The journaled lifecycle events, in order (forwarded).
    pub fn events(&self) -> &[BracketEvent] {
        self.bracket.events()
    }

    /// Accumulated realized P&L over closed exits, exact `Decimal` (losses are
    /// negative).
    pub fn realized_pnl(&self) -> Decimal {
        self.realized_pnl
    }

    /// Submit the bracket's entry order through the broker and record its
    /// broker order id.
    ///
    /// The tracker is *armed* on this id (the position opens only on the
    /// later [`SyntheticOco::on_entry_fill`]).
    ///
    /// # Errors
    /// Returns [`OcoError::AlreadySubmitted`] on a second call, or
    /// [`OcoError::Broker`] when the entry submission fails.
    pub fn submit_entry(&mut self, now: DateTime<Utc>) -> Result<String, OcoError> {
        if self.bracket.entry_broker_id.is_some() {
            return Err(OcoError::AlreadySubmitted);
        }
        let entry = self.bracket.spec.entry.clone();
        let broker_id =
            self.broker
                .submit_order(&entry, now)
                .map_err(|message| OcoError::Broker {
                    step: "entry submission",
                    message,
                })?;
        self.bracket.entry_broker_id = Some(broker_id.clone());
        Ok(broker_id)
    }

    /// Record the entry fill and arm the bracket's child orders.
    ///
    /// On success the bracket is open, the resting stop child (`#stop`) is
    /// submitted through the broker, and every target leg is submitted as a
    /// limit child (`#target{i}`); their broker order ids are recorded.
    ///
    /// # Errors
    /// - [`BracketError::NotActive`] when the bracket is closed or already
    ///   filled (surfaced as `"bracket not active: ..."`).
    /// - [`BracketError::InvalidSpec`] on an entry-fill quantity that does not
    ///   match the bracket entry quantity, or a fill on the wrong side of the
    ///   stop.
    /// - [`OcoError::Bracket`] wraps the two tracker errors above.
    /// - [`OcoError::Broker`] when a child order submission fails.
    pub fn on_entry_fill(
        &mut self,
        fill_price: Price,
        fill_qty: Quantity,
        ts: DateTime<Utc>,
    ) -> Result<(), OcoError> {
        self.bracket
            .tracker
            .on_entry_fill(fill_price, fill_qty, ts)
            .map_err(|e| OcoError::Bracket(e.to_string()))?;
        self.entry_fill = Some((fill_price, fill_qty));

        // Arm the resting stop child.
        let stop_req = self.stop_child_request();
        let stop_id = match self.broker.submit_order(&stop_req, ts) {
            Ok(id) => id,
            Err(message) => {
                // The venue may hold the stop although its ack was lost.
                self.bracket.unconfirmed_stop = Some(0);
                return Err(OcoError::Broker {
                    step: "stop child submission",
                    message,
                });
            }
        };
        self.bracket.stop_broker_id = Some(stop_id);

        // Arm every target leg as a limit child.
        for (index, target) in self.bracket.spec.targets.iter().enumerate() {
            let req = self.target_child_request(index, target);
            let id = self
                .broker
                .submit_order(&req, ts)
                .map_err(|message| OcoError::Broker {
                    step: "target child submission",
                    message: format!("leg {index}: {message}"),
                })?;
            self.bracket.target_broker_ids[index] = Some(id);
        }
        Ok(())
    }

    /// Drive the bracket with one bar: conservative stop-vs-target fills.
    ///
    /// Mirrors the intrabar policy of `tantra-ledger-oms`'s `TradeManager`:
    /// 1. The stop is checked first — when both the stop and a target sit
    ///    inside the bar's high/low, the stop wins.
    /// 2. Target-ladder legs fill front-first.
    ///
    /// Side effects through the broker:
    /// - On a target fill: the filled leg's order is closed, the resting stop
    ///   sibling is **cancelled** (OCO), and any remaining target order that
    ///   can no longer fill is shrunk away.
    /// - On a stop trigger: every remaining target sibling is cancelled.
    ///
    /// The `snapshot` is accepted for parity with the ledger manager's
    /// signature; the pure trigger logic consumes only the bar's high/low.
    pub fn on_bar(&mut self, bar: &tantra_core::Bar, _snapshot: &TradeSnapshot) -> Vec<OcoAction> {
        let mut actions = Vec::new();
        let ts = bar.timestamp;
        self.flush_stale_stops(ts);
        if self.bracket.is_closed() || self.entry_fill.is_none() {
            return actions;
        }
        let side = self.bracket.spec.entry.side;
        let stop = self.bracket.resting_stop();
        let mut filled_target = false;
        if let Err(e) = self.ensure_stop(ts) {
            actions.push(OcoAction::StopUnprotected {
                reason: e.to_string(),
            });
        }

        // 1. Stop-first.
        let stop_hit = match side {
            OrderSide::Buy => bar.low <= stop,
            OrderSide::Sell => bar.high >= stop,
        };
        if stop_hit {
            if self.bracket.stop_broker_id.is_none() {
                // Nothing rests at the venue, so the fill cannot be confirmed.
                if !self.bracket.stop_missing {
                    actions.push(OcoAction::StopUnprotected {
                        reason: "stop price crossed with no stop at the venue".to_string(),
                    });
                }
                return actions;
            }
            let qty = self.bracket.open_qty();
            // The stop filled: its own broker order is done, and every
            // remaining target sibling is cancelled (OCO close).
            if let Some(stop_id) = self.bracket.stop_broker_id.take() {
                let _ = self.broker.cancel_order(&stop_id, ts);
            }
            self.flush_stale_stops(ts);
            self.cancel_remaining_targets(ts);
            self.bracket
                .tracker
                .on_stop_trigger(stop, ts)
                .expect("stop trigger on an active, filled bracket");
            self.accrue_pnl(stop, qty);
            actions.push(OcoAction::StopTriggered { price: stop, qty });
            return actions;
        }

        // 2. Target ladder, front-first (FIFO).
        for index in 0..self.bracket.spec.targets.len() {
            if self.bracket.target_broker_ids[index].is_none() {
                continue; // already filled/cancelled
            }
            let (target_price, target_qty, target_reason) = {
                let target = &self.bracket.spec.targets[index];
                (target.price, target.qty, target.reason.clone())
            };
            let touched = match side {
                OrderSide::Buy => bar.high >= target_price,
                OrderSide::Sell => bar.low <= target_price,
            };
            if !touched {
                continue;
            }
            self.bracket
                .tracker
                .partial_exit(target_qty, target_price, &target_reason, ts)
                .expect("partial exit within the open quantity (validated ladder)");
            // The filled leg's own broker order is done.
            if let Some(id) = self.bracket.target_broker_ids[index].take() {
                let _ = self.broker.cancel_order(&id, ts);
            }
            // OCO: a target fill cancels the resting stop sibling (it covers
            // more than is still held); a new stop is armed below.
            if let Some(stop_id) = self.bracket.stop_broker_id.take()
                && self.broker.cancel_order(&stop_id, ts).is_err()
            {
                self.bracket.stale_order_ids.push(stop_id);
            }
            self.flush_stale_stops(ts);
            // Shrink any remaining target order that can no longer fill.
            self.shrink_remaining_targets(ts);
            self.accrue_pnl(target_price, target_qty);
            actions.push(OcoAction::TargetFilled {
                price: target_price,
                qty: target_qty,
                reason: target_reason,
            });
            filled_target = true;
        }
        // Re-arm the stop for the runner; never while an old stop may still
        // rest (two stops could turn the position short).
        if filled_target && !self.bracket.is_closed() && self.bracket.open_qty() > Quantity::ZERO {
            if !self.bracket.stale_order_ids.is_empty() {
                actions.push(OcoAction::StopUnprotected {
                    reason: "old stop cancel failed: the old, larger stop may still rest \
                             at the venue; new stop not submitted"
                        .to_string(),
                });
            } else if let Err(e) = self.ensure_stop(ts) {
                actions.push(OcoAction::StopUnprotected {
                    reason: e.to_string(),
                });
            }
        }
        actions
    }

    /// Arm a stop for the open quantity when the bracket is open and filled,
    /// no stop rests and no superseded stop is still queued for cancel.
    ///
    /// Returns whether a stop was submitted or adopted.
    ///
    /// When a stop whose ack was lost may rest, the venue's open orders are
    /// listed to adopt it. If the venue cannot list them, a stop is submitted
    /// anyway: a venue that cannot list orders must not leave the position
    /// unprotected for ever, and [`SyntheticOco::reconcile`] cancels a duplicate.
    ///
    /// # Errors
    /// [`OcoError::StopMissing`] while a vanished stop is unresolved.
    fn ensure_stop(&mut self, ts: DateTime<Utc>) -> Result<bool, OcoError> {
        if self.bracket.is_closed()
            || self.entry_fill.is_none()
            || self.bracket.open_qty() <= Quantity::ZERO
        {
            return Ok(false);
        }
        if self.bracket.stop_missing {
            return Err(OcoError::StopMissing);
        }
        if self.bracket.stop_broker_id.is_some() || !self.bracket.stale_order_ids.is_empty() {
            return Ok(false);
        }
        // A stop whose ack was lost may rest: adopt it instead of adding a second.
        if let Some(version) = self.bracket.unconfirmed_stop
            && let Ok(open) = self.broker.open_orders(ts)
        {
            self.bracket.unconfirmed_stop = None;
            let wanted = stop_leg_client_id_versioned(&self.bracket.bracket_id, version);
            if let Some(found) = open.iter().find(|o| o.client_order_id == Some(wanted)) {
                self.bracket.stop_broker_id = Some(found.broker_order_id.clone());
                return Ok(true);
            }
        }
        let next_version = self
            .bracket
            .stop_version
            .checked_add(1)
            .ok_or(OcoError::VersionExhausted)?;
        let req = self.stop_child_request_versioned(next_version);
        self.bracket.stop_version = next_version;
        match self.broker.submit_order(&req, ts) {
            Ok(id) => {
                self.bracket.stop_broker_id = Some(id);
                self.bracket.unconfirmed_stop = None;
                Ok(true)
            }
            Err(message) => {
                self.bracket.unconfirmed_stop = Some(next_version);
                Err(OcoError::Broker {
                    step: "stop submission",
                    message,
                })
            }
        }
    }

    /// Bring the bracket back in line with the venue's open orders.
    ///
    /// Call it after a restart or a broker outage. Queued stale stops the
    /// venue no longer lists are dropped; those still listed get one cancel
    /// retry (a failure keeps them queued). Any other resting stop of this
    /// bracket (client ids `#stop.{0..=version}`; a failed submit uses its number
    /// up, so a stop whose ack was lost is covered) is cancelled. If the current
    /// stop is gone from the venue while the bracket is open and filled, it
    /// may have filled: it is forgotten, `stop_missing` is set and nothing is
    /// armed until [`SyntheticOco::resolve_missing_stop`] is called.
    ///
    /// # Errors
    /// [`OcoError::OpenOrdersUnavailable`] when the venue cannot list its open
    /// orders (nothing is changed); [`OcoError::Broker`] when arming a missing
    /// stop fails (the rest of the report is then lost; the bracket stays
    /// unprotected until a later bar, trail or reconcile).
    pub fn reconcile(&mut self, ts: DateTime<Utc>) -> Result<ReconcileReport, OcoError> {
        let open = self
            .broker
            .open_orders(ts)
            .map_err(OcoError::OpenOrdersUnavailable)?;
        let listed: std::collections::HashSet<&str> =
            open.iter().map(|o| o.broker_order_id.as_str()).collect();
        let mut report = ReconcileReport::default();

        let mut handled: Vec<String> = Vec::new();
        for id in std::mem::take(&mut self.bracket.stale_order_ids) {
            if !listed.contains(id.as_str()) {
                report.dropped_stale += 1;
            } else if self.broker.cancel_order(&id, ts).is_ok() {
                report.dropped_stale += 1;
                handled.push(id);
            } else {
                self.bracket.stale_cancel_failures += 1;
                handled.push(id.clone());
                self.bracket.stale_order_ids.push(id);
            }
        }

        let stop_ids: Vec<Uuid> = (0..=self.bracket.stop_version)
            .map(|v| stop_leg_client_id_versioned(&self.bracket.bracket_id, v))
            .collect();
        for order in &open {
            let is_stop = order.client_order_id.is_some_and(|c| stop_ids.contains(&c));
            let id = order.broker_order_id.as_str();
            if !is_stop
                || self.bracket.stop_broker_id.as_deref() == Some(id)
                || handled.iter().any(|h| h == id)
            {
                continue;
            }
            if self.broker.cancel_order(id, ts).is_ok() {
                report.cancelled_orphans += 1;
            } else {
                self.bracket.stale_cancel_failures += 1;
                self.bracket.stale_order_ids.push(id.to_string());
            }
        }

        if let Some(current) = self.bracket.stop_broker_id.as_deref()
            && !listed.contains(current)
            && !self.bracket.is_closed()
            && self.bracket.open_qty() > Quantity::ZERO
        {
            // It may have filled while the process was down: do not re-arm.
            self.bracket.stop_broker_id = None;
            self.bracket.stop_missing = true;
        }
        report.stop_missing = self.bracket.stop_missing;
        if !self.bracket.stop_missing {
            report.rearmed = self.ensure_stop(ts)?;
        }
        Ok(report)
    }

    /// Trail the resting stop to `new_stop` (a never-widening move) and push
    /// the move to the broker.
    ///
    /// The sync [`BrokerAdapter`] port has no modify verb, so the move is
    /// **submit-new-then-cancel-old**: the replacement stop is submitted under
    /// the next versioned client id (`#stop.{n}`) first, so a resting stop
    /// exists at every instant. If the replacement is rejected the tracker is
    /// rolled back and the old stop is untouched. If only the old stop's cancel
    /// fails, the new stop rests, the tracker stays advanced, and the stale
    /// order id is queued for retry ([`SyntheticBracket::stale_order_ids`]).
    ///
    /// # Errors
    /// See [`TrailError`].
    pub fn trail_stop(&mut self, new_stop: Price, ts: DateTime<Utc>) -> Result<(), TrailError> {
        self.flush_stale_stops(ts);
        self.ensure_stop(ts)
            .map_err(|e| TrailError::ReplacementRejected(e.to_string()))?;
        let qty = self.bracket.open_qty();
        let snapshot = self.bracket.tracker.clone();
        self.bracket
            .tracker
            .modify_stop(new_stop, Some(qty), ts)
            .map_err(|e| TrailError::Bracket(e.to_string()))?;

        let Some(next_version) = self.bracket.stop_version.checked_add(1) else {
            self.bracket.tracker = snapshot;
            return Err(TrailError::VersionExhausted);
        };
        let req = self.stop_child_request_versioned(next_version);
        // The number is used up even on failure: the venue may hold the order.
        self.bracket.stop_version = next_version;
        let new_id = match self.broker.submit_order(&req, ts) {
            Ok(id) => id,
            Err(e) => {
                // The ack may be lost although the replacement rests: adopt it.
                let wanted = stop_leg_client_id_versioned(&self.bracket.bracket_id, next_version);
                let found = self.broker.open_orders(ts).ok().and_then(|open| {
                    open.into_iter()
                        .find(|o| o.client_order_id == Some(wanted))
                        .map(|o| o.broker_order_id)
                });
                match found {
                    Some(id) => id,
                    None => {
                        self.bracket.tracker = snapshot;
                        return Err(TrailError::ReplacementRejected(e));
                    }
                }
            }
        };
        let old = self.bracket.stop_broker_id.replace(new_id);
        if let Some(old_id) = old
            && let Err(e) = self.broker.cancel_order(&old_id, ts)
        {
            self.bracket.stale_order_ids.push(old_id);
            return Err(TrailError::StaleCancelPending(e));
        }
        Ok(())
    }

    /// Resolve a stop that vanished from the venue (see [`ReconcileReport::stop_missing`]).
    ///
    /// `Some((price, qty))` means the stop filled: it is applied like a stop
    /// trigger for `qty` (a full fill closes the bracket, a smaller one is a
    /// partial exit), the remaining targets are cancelled and P&L accrues.
    /// `None` means it was cancelled: a new stop is armed.
    ///
    /// # Errors
    /// [`OcoError::NoMissingStop`] when no stop is missing;
    /// [`OcoError::Bracket`] when the fill quantity is zero or above the open
    /// quantity, or the tracker refuses it; [`OcoError::Broker`] when arming
    /// the new stop fails (the missing flag is cleared; a later bar arms it).
    pub fn resolve_missing_stop(
        &mut self,
        filled: Option<(Price, Quantity)>,
        ts: DateTime<Utc>,
    ) -> Result<(), OcoError> {
        if !self.bracket.stop_missing {
            return Err(OcoError::NoMissingStop);
        }
        let Some((price, qty)) = filled else {
            self.bracket.stop_missing = false;
            self.ensure_stop(ts)?;
            return Ok(());
        };
        let open = self.bracket.open_qty();
        if qty <= Quantity::ZERO || qty > open {
            return Err(OcoError::Bracket(
                "stop fill quantity must be positive and within the open quantity".to_string(),
            ));
        }
        if qty == open {
            self.bracket.tracker.on_stop_trigger(price, ts)
        } else {
            self.bracket
                .tracker
                .partial_exit(qty, price, "stop partial fill", ts)
        }
        .map_err(|e| OcoError::Bracket(e.to_string()))?;
        self.cancel_remaining_targets(ts);
        self.accrue_pnl(price, qty);
        self.bracket.stop_missing = false;
        Ok(())
    }

    /// Retry cancelling superseded stops; failures stay queued.
    fn flush_stale_stops(&mut self, ts: DateTime<Utc>) {
        let pending = std::mem::take(&mut self.bracket.stale_order_ids);
        for id in pending {
            if let Err(e) = self.broker.cancel_order(&id, ts) {
                self.bracket.stale_cancel_failures += 1;
                tracing::error!(
                    bracket = %self.bracket.bracket_id,
                    stale_order = %id,
                    error = %e,
                    "stale stop cancel retry failed; requeued (reconcile with broker)"
                );
                self.bracket.stale_order_ids.push(id);
            }
        }
    }

    /// Build the resting stop child order (exit side, current resting stop,
    /// remaining open quantity, deterministic `#stop` client id).
    fn stop_child_request(&self) -> OrderRequest {
        self.stop_child_request_versioned(self.bracket.stop_version)
    }

    /// [`Self::stop_child_request`] under an explicit trail generation.
    fn stop_child_request_versioned(&self, version: u32) -> OrderRequest {
        OrderRequest::with_id(
            stop_leg_client_id_versioned(&self.bracket.bracket_id, version),
            self.bracket.spec.entry.instrument.clone(),
            self.bracket.spec.entry.side.opposite(),
            OrderType::StopLoss(self.bracket.resting_stop()),
            self.bracket.open_qty(),
            self.bracket.spec.entry.algo_id.clone(),
        )
    }

    /// Build one target leg's limit child order (exit side, leg limit price
    /// and quantity, deterministic `#target{i}` client id).
    fn target_child_request(&self, index: usize, target: &PlannedTarget) -> OrderRequest {
        OrderRequest::with_id(
            target_leg_client_id(&self.bracket.bracket_id, index),
            self.bracket.spec.entry.instrument.clone(),
            self.bracket.spec.entry.side.opposite(),
            OrderType::Limit(target.price),
            target.qty,
            self.bracket.spec.entry.algo_id.clone(),
        )
    }

    /// Cancel every remaining target sibling through the broker (stop-trigger
    /// OCO close). Tolerant of already-closed legs.
    fn cancel_remaining_targets(&mut self, ts: DateTime<Utc>) {
        for slot in &mut self.bracket.target_broker_ids {
            if let Some(id) = slot.take()
                && self.broker.cancel_order(&id, ts).is_err()
            {
                self.bracket.stale_order_ids.push(id);
            }
        }
    }

    /// Shrink (cancel) any remaining target order whose quantity can no longer
    /// fill against the remaining open quantity. A validated ladder never
    /// needs this; it is a defensive OCO consistency guard.
    fn shrink_remaining_targets(&mut self, ts: DateTime<Utc>) {
        let open = self.bracket.open_qty();
        for index in 0..self.bracket.spec.targets.len() {
            if self.bracket.target_broker_ids[index].is_none() {
                continue;
            }
            if self.bracket.spec.targets[index].qty > open
                && let Some(id) = self.bracket.target_broker_ids[index].take()
                && self.broker.cancel_order(&id, ts).is_err()
            {
                self.bracket.stale_order_ids.push(id);
            }
        }
    }

    /// Accrue realized P&L for a closed exit: `(exit − entry) × qty` for longs,
    /// `(entry − exit) × qty` for shorts — exact `Decimal`.
    fn accrue_pnl(&mut self, exit: Price, qty: Quantity) {
        let (entry, _) = self
            .entry_fill
            .expect("entry fill recorded before any exit is accrued");
        let delta = match self.bracket.spec.entry.side {
            OrderSide::Buy => exit.value() - entry.value(),
            OrderSide::Sell => entry.value() - exit.value(),
        };
        self.realized_pnl += delta * qty.value();
    }
}

/// Convenience `Arc` alias for the owned-broker construction style.
pub type ArcBrokerAdapter = Arc<dyn BrokerAdapter>;

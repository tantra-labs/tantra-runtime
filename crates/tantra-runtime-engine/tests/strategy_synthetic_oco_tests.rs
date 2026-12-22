//! Synthetic-OCO bracket driver tests (T12.5 follow-on).
//!
//! Verifies the `SyntheticOco` / `SyntheticBracket` emulation over exec's
//! `BracketTracker`:
//! - plan → spec translation (entry / stop / targets / trail round-trip),
//! - the full long lifecycle on `PaperAdapter` (arm → target fill → OCO stop
//!   cancel → monotone trail → stop trigger → close) with exact realized P&L,
//! - conservative stop-first bars (stop wins when both stop and target are
//!   inside the bar),
//! - deterministic client order ids (same seed ⇒ byte-identical broker order
//!   id sequences),
//! - the mirrored short-side lifecycle,
//! - the `Dispatcher::dispatch_bracket` risk-gated wiring.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tantra_core::{
    Bar, Exchange, InstrumentId, Money, OrderSide, OrderType, Price, Quantity, uuid::Uuid,
};
use tantra_exec_paper::OrderState;
use tantra_ledger::oms::TradeSnapshot;
use tantra_research::{PlannedTarget, TradePlan, TrailRule, TrailSpec};
use tantra_risk::{RiskEngine, SharedRiskEngine};
use tantra_runtime_engine::strategy::{
    DispatchError, Dispatcher, OcoAction, PaperAdapter, SyntheticOco, child_client_id,
    entry_client_id, plan_to_spec, plan_to_spec_with_id, stop_leg_client_id,
    stop_leg_client_id_versioned, target_leg_client_id,
};

/// Fixed injected timestamps keep every lifecycle byte-deterministic.
fn at(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(secs, 0).expect("valid timestamp")
}

fn nifty() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "NIFTY").unwrap()
}

fn price(s: &str) -> Price {
    Price::from_rupees(s).unwrap()
}

fn qty(n: u64) -> Quantity {
    Quantity::from_u64(n)
}

fn dec(s: &str) -> Decimal {
    Decimal::from_str_exact(s).unwrap()
}

/// A 2-leg long `TradePlan`: entry 100, stop 95, targets 110 (10) + 120 (5),
/// 30 shares, percent trailing.
fn long_plan() -> TradePlan {
    TradePlan {
        instrument: nifty(),
        side: OrderSide::Buy,
        entry: price("100.00"),
        initial_stop: price("95.00"),
        risk_per_unit: dec("5.00"),
        quantity: qty(30),
        risk_at_stake: Money::inr(dec("150.00")),
        targets: vec![
            PlannedTarget {
                price: price("110.00"),
                qty: qty(10),
                reason: "target 1 at 1R".into(),
            },
            PlannedTarget {
                price: price("120.00"),
                qty: qty(5),
                reason: "target 2 at 2R".into(),
            },
        ],
        trail: TrailSpec {
            rule: TrailRule::Percent(dec("2.00")),
            activation_after_r: dec("1.00"),
            breakeven_after: None,
            time_stop: None,
        },
        reward_risk: dec("2.00"),
        spec_version: 1,
        rationale: "test long bracket".into(),
    }
}

/// The mirrored 2-leg short `TradePlan`: sell entry 100, stop 105 (above),
/// cover targets 90 (10) + 80 (5).
fn short_plan() -> TradePlan {
    TradePlan {
        instrument: nifty(),
        side: OrderSide::Sell,
        entry: price("100.00"),
        initial_stop: price("105.00"),
        risk_per_unit: dec("5.00"),
        quantity: qty(30),
        risk_at_stake: Money::inr(dec("150.00")),
        targets: vec![
            PlannedTarget {
                price: price("90.00"),
                qty: qty(10),
                reason: "target 1 at 1R".into(),
            },
            PlannedTarget {
                price: price("80.00"),
                qty: qty(5),
                reason: "target 2 at 2R".into(),
            },
        ],
        trail: TrailSpec {
            rule: TrailRule::Percent(dec("2.00")),
            activation_after_r: dec("1.00"),
            breakeven_after: None,
            time_stop: None,
        },
        reward_risk: dec("2.00"),
        spec_version: 1,
        rationale: "test short bracket".into(),
    }
}

/// A bar with the given open/high/low/close at `t` seconds.
fn make_bar(open: &str, high: &str, low: &str, close: &str, t: i64) -> Bar {
    Bar {
        instrument: nifty(),
        open: price(open),
        high: price(high),
        low: price(low),
        close: price(close),
        volume: qty(1_000),
        timestamp: at(t),
        interval: tantra_core::Timeframe::M1,
    }
}

/// A minimal injected snapshot for `on_bar` (the trigger logic consumes only
/// the bar's high/low).
fn snapshot(t: i64) -> TradeSnapshot {
    TradeSnapshot {
        last_price: price("0.00"),
        atr: None,
        ma_values: Vec::new(),
        high: None,
        low: None,
        timestamp: at(t),
    }
}

// ---------------------------------------------------------------------------
// (a) plan → spec translation
// ---------------------------------------------------------------------------

#[test]
fn plan_to_spec_translates_entry_stop_targets_trail() {
    let plan = long_plan();
    let spec = plan_to_spec(&plan).expect("plan translates");

    // Entry: side, quantity, deterministic limit at plan.entry.
    assert_eq!(spec.entry.side, OrderSide::Buy);
    assert_eq!(spec.entry.quantity, qty(30));
    assert_eq!(spec.entry.order_type, OrderType::Limit(price("100.00")));
    // Deterministic client order id derived from the plan.
    let plan_id = tantra_runtime_engine::strategy::plan_client_order_id(&plan);
    assert_eq!(spec.entry.client_order_id, plan_id);

    // Stop.
    assert_eq!(spec.initial_stop, price("95.00"));

    // Target ladder round-trips exactly.
    assert_eq!(spec.targets, plan.targets);

    // Trail rule is lifted from the plan's TrailSpec.
    assert_eq!(spec.trail, Some(TrailRule::Percent(dec("2.00"))));
}

#[test]
fn plan_to_spec_with_id_keys_children_deterministically() {
    let plan = long_plan();
    let bracket_id = "BRK-00000000000000000000000000000042";
    let spec = plan_to_spec_with_id(&plan, entry_client_id(bracket_id)).expect("translates");

    // Child client ids derive from the bracket id, never a fresh UUID.
    assert_eq!(spec.entry.client_order_id, entry_client_id(bracket_id));
    assert_eq!(
        stop_leg_client_id(bracket_id),
        child_client_id(bracket_id, "stop")
    );
    assert_eq!(
        target_leg_client_id(bracket_id, 1),
        child_client_id(bracket_id, "target1")
    );
}

// ---------------------------------------------------------------------------
// (b) full long lifecycle on PaperAdapter
// ---------------------------------------------------------------------------

#[test]
fn full_long_lifecycle_target_fill_oco_cancel_trail_stop_trigger() {
    let seed = 0x0000_0000_0000_0000_0000_0000_0000_0001u128;
    let paper = PaperAdapter::new(dec("1000000.00"));
    let paper_view = paper.clone();
    paper.set_market_price(nifty(), dec("100.00"));

    let spec = plan_to_spec(&long_plan()).expect("translates");
    let mut oco = SyntheticOco::new(spec, &paper, seed, at(1000)).expect("bracket opens");

    // 1. Submit the entry.
    let entry_id = oco.submit_entry(at(1001)).expect("entry submits");
    assert!(paper_view.orders().contains_key(&entry_id));
    assert!(!oco.is_closed());
    assert_eq!(oco.open_qty(), Quantity::ZERO);

    // 2. Entry fills: stop child + both target legs are armed.
    oco.on_entry_fill(price("100.00"), qty(30), at(1002))
        .expect("entry fills");
    let stop_id = oco
        .bracket()
        .stop_broker_id()
        .expect("stop child armed")
        .to_string();
    let _t1_id = oco.bracket().target_broker_ids()[0]
        .clone()
        .expect("target 1 armed");
    let t2_id = oco.bracket().target_broker_ids()[1]
        .clone()
        .expect("target 2 armed");
    assert_eq!(oco.open_qty(), qty(30));
    // Stop child carries the deterministic #stop client id.
    let bracket_id = oco.bracket().bracket_id().to_string();
    let orders = paper_view.orders();
    let stop_req = orders.get(&stop_id).expect("stop order on venue");
    assert_eq!(stop_req.client_order_id, stop_leg_client_id(&bracket_id));
    drop(orders);

    // 3. A bar pierces target 1 (but not the stop): TargetFilled, and the OCO
    //    stop sibling is CANCELED via the broker.
    let bar = make_bar("105.00", "111.00", "104.00", "110.50", 1003);
    let actions = oco.on_bar(&bar, &snapshot(1003));
    assert_eq!(
        actions,
        vec![OcoAction::TargetFilled {
            price: price("110.00"),
            qty: qty(10),
            reason: "target 1 at 1R".into(),
        }]
    );
    assert_eq!(
        paper_view.order_state(&stop_id),
        Some(OrderState::Cancelled),
        "stop sibling must be cancelled by the broker when a target leg fills"
    );
    // The stop is re-armed for the runner under the next version.
    let runner_stop_id = oco
        .bracket()
        .stop_broker_id()
        .expect("stop re-armed for the runner")
        .to_string();
    assert_ne!(runner_stop_id, stop_id);
    assert_eq!(oco.bracket().stop_version(), 1);
    let orders = paper_view.orders();
    let runner_stop = orders.get(&runner_stop_id).expect("runner stop on venue");
    assert_eq!(runner_stop.quantity, qty(20));
    assert_eq!(
        runner_stop.client_order_id,
        stop_leg_client_id_versioned(&bracket_id, 1)
    );
    drop(orders);
    // Bracket still open for the runner.
    assert!(!oco.is_closed());
    assert_eq!(oco.open_qty(), qty(20));
    // Realized P&L after the first leg: (110 - 100) × 10 = 100.
    assert_eq!(oco.realized_pnl(), dec("100.00"));

    // 4. Trail the stop tighter (monotone: 95 → 98) — cancel+resubmit the
    //    #stop child with the same deterministic client id.
    oco.trail_stop(price("98.00"), at(1004))
        .expect("trail tightens");
    assert_eq!(oco.resting_stop(), price("98.00"));
    let new_stop_id = oco.bracket().stop_broker_id().expect("stop re-armed");
    assert_ne!(new_stop_id, runner_stop_id);
    assert_eq!(
        paper_view.order_state(&runner_stop_id),
        Some(OrderState::Cancelled),
        "the superseded runner stop is cancelled by the trail"
    );
    let orders = paper_view.orders();
    let rearmed = orders.get(new_stop_id).expect("re-armed stop");
    assert_eq!(
        rearmed.client_order_id,
        stop_leg_client_id_versioned(&bracket_id, 2)
    );
    assert_eq!(
        rearmed.quantity,
        qty(20),
        "re-armed stop must cover only the runner quantity"
    );
    // A widening move is refused (monotone).
    assert!(
        oco.trail_stop(price("96.00"), at(1005)).is_err(),
        "stop must never widen risk"
    );

    // 5. A later bar hits the stop: StopTriggered, remaining targets canceled,
    //    bracket closed, exact realized P&L.
    let bar = make_bar("99.00", "99.50", "97.00", "97.50", 1006);
    let actions = oco.on_bar(&bar, &snapshot(1006));
    assert_eq!(
        actions,
        vec![OcoAction::StopTriggered {
            price: price("98.00"),
            qty: qty(20),
        }]
    );
    assert_eq!(
        paper_view.order_state(&t2_id),
        Some(OrderState::Cancelled),
        "remaining target sibling must be canceled on stop trigger"
    );
    assert!(oco.is_closed());
    assert_eq!(oco.open_qty(), Quantity::ZERO);
    // Realized P&L: target 1 (110-100)×10 = +100; stop (98-100)×20 = -40.
    assert_eq!(oco.realized_pnl(), dec("60.00"));
}

// ---------------------------------------------------------------------------
// (c) conservative stop-first
// ---------------------------------------------------------------------------

#[test]
fn bar_containing_stop_and_target_triggers_stop_only() {
    let seed = 0x0000_0000_0000_0000_0000_0000_0000_0003u128;
    let paper = PaperAdapter::new(dec("1000000.00"));
    paper.set_market_price(nifty(), dec("100.00"));

    let spec = plan_to_spec(&long_plan()).expect("translates");
    let mut oco = SyntheticOco::new(spec, &paper, seed, at(1000)).expect("opens");
    oco.submit_entry(at(1001)).expect("entry submits");
    oco.on_entry_fill(price("100.00"), qty(30), at(1002))
        .expect("fills");

    // A bar whose high pierces target 1 (110) AND whose low pierces the stop
    // (95): the stop wins — conservative, no target fill.
    let bar = make_bar("105.00", "112.00", "94.00", "96.00", 1003);
    let actions = oco.on_bar(&bar, &snapshot(1003));
    assert_eq!(
        actions,
        vec![OcoAction::StopTriggered {
            price: price("95.00"),
            qty: qty(30),
        }]
    );
    assert!(oco.is_closed());
    // No target leg realized: stop closes the full 30 at (95-100) → -150.
    assert_eq!(oco.realized_pnl(), dec("-150.00"));
}

// ---------------------------------------------------------------------------
// (d) deterministic client order ids / replay
// ---------------------------------------------------------------------------

/// The client-order-id sequence produced by one full lifecycle on a fresh
/// venue, keyed by seed: entry id, stop id, target ids, then the re-armed
/// stop id. This is the true replay key — the venue mints sequential broker
/// ids regardless of seed, while every *client* id derives from the seed.
fn lifecycle_client_id_sequence(seed: u128) -> Vec<Uuid> {
    let paper = PaperAdapter::new(dec("1000000.00"));
    paper.set_market_price(nifty(), dec("100.00"));
    let spec = plan_to_spec_with_id(&long_plan(), entry_client_id(&format!("BRK-{seed:032x}")))
        .expect("translates");
    let mut oco = SyntheticOco::new(spec, &paper, seed, at(1000)).expect("opens");

    let mut broker_ids = vec![oco.submit_entry(at(1001)).expect("entry submits")];
    oco.on_entry_fill(price("100.00"), qty(30), at(1002))
        .expect("fills");
    broker_ids.push(
        oco.bracket()
            .stop_broker_id()
            .expect("stop armed")
            .to_string(),
    );
    broker_ids.extend(
        oco.bracket()
            .target_broker_ids()
            .iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>(),
    );
    oco.trail_stop(price("98.00"), at(1003)).expect("trail");
    broker_ids.push(
        oco.bracket()
            .stop_broker_id()
            .expect("stop re-armed")
            .to_string(),
    );

    let orders = paper.orders();
    broker_ids
        .into_iter()
        .map(|id| orders[&id].client_order_id.as_uuid())
        .collect()
}

#[test]
fn same_seed_produces_byte_identical_client_order_id_sequences() {
    let seed = 0x0000_0000_0000_0000_0000_0000_0000_0004u128;
    let first = lifecycle_client_id_sequence(seed);
    let second = lifecycle_client_id_sequence(seed);
    assert_eq!(
        first, second,
        "same seed ⇒ identical client order id sequence (replay)"
    );
    assert_eq!(first.len(), 5);

    // Different seeds must diverge (every leg's client id derives from the
    // bracket id, which derives from the seed).
    let other = lifecycle_client_id_sequence(seed + 1);
    assert_ne!(first, other);
}

// ---------------------------------------------------------------------------
// (e) short side
// ---------------------------------------------------------------------------

#[test]
fn full_short_lifecycle_mirrors_long() {
    let seed = 0x0000_0000_0000_0000_0000_0000_0000_0005u128;
    let paper = PaperAdapter::new(dec("1000000.00"));
    let paper_view = paper.clone();
    paper.set_market_price(nifty(), dec("100.00"));

    let spec = plan_to_spec(&short_plan()).expect("translates");
    let mut oco = SyntheticOco::new(spec, &paper, seed, at(1000)).expect("opens");
    oco.submit_entry(at(1001)).expect("entry submits");
    oco.on_entry_fill(price("100.00"), qty(30), at(1002))
        .expect("fills");

    // Entry leg is a sell limit at plan.entry.
    let entry_req = oco.bracket().spec().entry.clone();
    assert_eq!(entry_req.side, OrderSide::Sell);
    assert_eq!(entry_req.order_type, OrderType::Limit(price("100.00")));
    let stop_id = oco
        .bracket()
        .stop_broker_id()
        .expect("stop armed")
        .to_string();

    // A bar pierces cover target 1 (90) from above: TargetFilled.
    let bar = make_bar("95.00", "102.00", "88.00", "91.00", 1003);
    let actions = oco.on_bar(&bar, &snapshot(1003));
    assert_eq!(
        actions,
        vec![OcoAction::TargetFilled {
            price: price("90.00"),
            qty: qty(10),
            reason: "target 1 at 1R".into(),
        }]
    );
    assert_eq!(
        paper_view.order_state(&stop_id),
        Some(OrderState::Cancelled),
        "short stop sibling must be cancelled on a cover-target fill"
    );
    assert_eq!(oco.open_qty(), qty(20));
    // Realized so far: (100 - 90) × 10 = +100.
    assert_eq!(oco.realized_pnl(), dec("100.00"));

    // Short stop tightens downward (105 → 103).
    oco.trail_stop(price("103.00"), at(1004))
        .expect("trail tightens");
    assert_eq!(oco.resting_stop(), price("103.00"));

    // A bar whose high pierces the 103 stop: StopTriggered closes the runner.
    let bar = make_bar("100.00", "104.00", "101.00", "103.50", 1005);
    let actions = oco.on_bar(&bar, &snapshot(1005));
    assert_eq!(
        actions,
        vec![OcoAction::StopTriggered {
            price: price("103.00"),
            qty: qty(20),
        }]
    );
    assert!(oco.is_closed());
    // Realized: +100 + (100 - 103) × 20 = 100 - 60 = 40.
    assert_eq!(oco.realized_pnl(), dec("40.00"));
}

// ---------------------------------------------------------------------------
// Dispatcher wiring
// ---------------------------------------------------------------------------

#[test]
fn dispatch_bracket_risk_gates_and_submits_entry() {
    let paper = PaperAdapter::new(dec("1000000.00"));
    let paper_view = paper.clone();
    paper.set_market_price(nifty(), dec("100.00"));

    let mut dispatcher = Dispatcher::new(
        SharedRiskEngine::new(RiskEngine::default()),
        Box::new(paper),
    );
    let spec = plan_to_spec(&long_plan()).expect("translates");

    let entry_id = dispatcher
        .dispatch_bracket(spec, at(1000))
        .expect("bracket entry dispatches");
    assert!(entry_id.starts_with("PAPER-"));
    assert!(paper_view.orders().contains_key(&entry_id));
}

#[test]
fn dispatch_bracket_halted_risk_gate_refuses_entry() {
    let paper = PaperAdapter::new(dec("1000000.00"));
    let paper_view = paper.clone();

    let mut risk_engine = RiskEngine::default();
    risk_engine.global_state = tantra_risk::GlobalState::Halted {
        reason: "emergency kill switch".into(),
        halted_at: Utc::now(),
    };
    let mut dispatcher = Dispatcher::new(SharedRiskEngine::new(risk_engine), Box::new(paper));
    let spec = plan_to_spec(&long_plan()).expect("translates");

    let err = dispatcher
        .dispatch_bracket(spec, at(1000))
        .expect_err("must be refused by the risk gate");
    match err {
        DispatchError::RiskRefusal(refusal) => {
            assert_eq!(refusal.rule(), "global_halt");
        }
        other => panic!("expected RiskRefusal, got {other:?}"),
    }
    assert_eq!(paper_view.orders().len(), 0);
}

// ---------------------------------------------------------------------------
// Trail atomicity (runtime gap 0031): a stop always rests, or the tracker is
// unchanged, whichever broker step fails.
// ---------------------------------------------------------------------------

mod trail_atomicity {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tantra_core::OrderRequest;
    use tantra_exec_core::sim::SimOpenOrder;
    use tantra_runtime_engine::strategy::{BrokerAdapter, OcoError, TrailError};

    /// Paper venue whose submit/cancel can be made to fail on demand.
    struct Flaky {
        inner: PaperAdapter,
        fail_submit: AtomicBool,
        fail_cancel: AtomicBool,
        fail_open: AtomicBool,
        /// Submit reaches the venue but the ack is lost (unknown outcome).
        ghost_submit: AtomicBool,
    }

    impl BrokerAdapter for Flaky {
        fn broker_name(&self) -> &'static str {
            "flaky"
        }
        fn submit_order(&self, o: &OrderRequest, now: DateTime<Utc>) -> Result<String, String> {
            if self.fail_submit.load(Ordering::SeqCst) {
                return Err("submit down".into());
            }
            let id = self.inner.submit_order(o, now)?;
            if self.ghost_submit.load(Ordering::SeqCst) {
                return Err("ack lost".into());
            }
            Ok(id)
        }
        fn cancel_order(&self, id: &str, now: DateTime<Utc>) -> Result<(), String> {
            if self.fail_cancel.load(Ordering::SeqCst) {
                return Err("cancel down".into());
            }
            self.inner.cancel_order(id, now)
        }
        fn open_orders(&self, now: DateTime<Utc>) -> Result<Vec<SimOpenOrder>, String> {
            if self.fail_open.load(Ordering::SeqCst) {
                return Err("open orders down".into());
            }
            self.inner.open_orders(now)
        }
    }

    fn armed() -> (Flaky, PaperAdapter) {
        let paper = PaperAdapter::new(dec("1000000.00"));
        paper.set_market_price(nifty(), dec("100.00"));
        let view = paper.clone();
        (
            Flaky {
                inner: paper,
                fail_submit: AtomicBool::new(false),
                fail_cancel: AtomicBool::new(false),
                fail_open: AtomicBool::new(false),
                ghost_submit: AtomicBool::new(false),
            },
            view,
        )
    }

    #[test]
    fn failed_replacement_submit_rolls_back_and_keeps_old_stop() {
        let (flaky, _view) = armed();
        let spec = plan_to_spec(&long_plan()).unwrap();
        let mut oco = SyntheticOco::new(spec, &flaky, 7, at(1000)).unwrap();
        oco.submit_entry(at(1001)).unwrap();
        oco.on_entry_fill(price("100.00"), qty(30), at(1002))
            .unwrap();
        let old = oco.bracket().stop_broker_id().unwrap().to_string();
        let events_before = oco.events().len();

        flaky.fail_submit.store(true, Ordering::SeqCst);
        let err = oco.trail_stop(price("98.00"), at(1003)).unwrap_err();
        assert!(matches!(err, TrailError::ReplacementRejected(_)), "{err:?}");

        assert_eq!(oco.resting_stop(), price("95.00"), "tracker rolled back");
        assert_eq!(oco.events().len(), events_before, "no phantom event");
        assert_eq!(oco.bracket().stop_broker_id(), Some(old.as_str()));
        assert_eq!(
            oco.bracket().stop_version(),
            1,
            "a failed submit uses its number up: the venue may hold that order"
        );

        // Resumable: the same trail succeeds once the broker recovers, under a new number.
        flaky.fail_submit.store(false, Ordering::SeqCst);
        oco.trail_stop(price("98.00"), at(1004)).unwrap();
        assert_eq!(oco.resting_stop(), price("98.00"));
        assert_eq!(oco.bracket().stop_version(), 2);
    }

    #[test]
    fn failed_old_stop_cancel_leaves_new_stop_resting_and_queues_retry() {
        let (flaky, view) = armed();
        let spec = plan_to_spec(&long_plan()).unwrap();
        let mut oco = SyntheticOco::new(spec, &flaky, 8, at(1000)).unwrap();
        oco.submit_entry(at(1001)).unwrap();
        oco.on_entry_fill(price("100.00"), qty(30), at(1002))
            .unwrap();
        let old = oco.bracket().stop_broker_id().unwrap().to_string();

        flaky.fail_cancel.store(true, Ordering::SeqCst);
        let err = oco.trail_stop(price("98.00"), at(1003)).unwrap_err();
        assert!(matches!(err, TrailError::StaleCancelPending(_)), "{err:?}");

        let new = oco.bracket().stop_broker_id().expect("new stop rests");
        assert_ne!(new, old);
        assert_eq!(oco.resting_stop(), price("98.00"));
        assert_eq!(oco.bracket().stale_order_ids(), std::slice::from_ref(&old));
        assert!(view.orders().contains_key(new));

        // The next trail retries the stale cancel first.
        flaky.fail_cancel.store(false, Ordering::SeqCst);
        oco.trail_stop(price("99.00"), at(1004)).unwrap();
        assert!(oco.bracket().stale_order_ids().is_empty());
    }

    #[test]
    fn stale_cancel_retry_failures_are_counted_not_swallowed() {
        let (flaky, _view) = armed();
        let spec = plan_to_spec(&long_plan()).unwrap();
        let mut oco = SyntheticOco::new(spec, &flaky, 9, at(1000)).unwrap();
        oco.submit_entry(at(1001)).unwrap();
        oco.on_entry_fill(price("100.00"), qty(30), at(1002))
            .unwrap();
        flaky.fail_cancel.store(true, Ordering::SeqCst);
        let _ = oco.trail_stop(price("98.00"), at(1003)).unwrap_err();
        assert_eq!(oco.bracket().stale_cancel_failures(), 0);

        // Next trail first retries the stale cancel, which fails again.
        let _ = oco.trail_stop(price("99.00"), at(1004));
        assert!(oco.bracket().stale_cancel_failures() >= 1);
    }

    // -- helpers for the re-arm and reconcile tests ------------------------

    fn open_oco(flaky: &Flaky, seed: u128) -> SyntheticOco<'_> {
        let spec = plan_to_spec(&long_plan()).unwrap();
        let mut oco = SyntheticOco::new(spec, flaky, seed, at(1000)).unwrap();
        oco.submit_entry(at(1001)).unwrap();
        oco.on_entry_fill(price("100.00"), qty(30), at(1002))
            .unwrap();
        oco
    }

    /// Stops of this bracket still resting at the venue.
    fn resting_stops(view: &PaperAdapter, bracket_id: &str, upto: u32) -> Vec<SimOpenOrder> {
        let ids: Vec<_> = (0..=upto)
            .map(|v| stop_leg_client_id_versioned(bracket_id, v))
            .collect();
        view.open_orders(at(9999))
            .unwrap()
            .into_iter()
            .filter(|o| o.client_order_id.is_some_and(|c| ids.contains(&c)))
            .collect()
    }

    fn target_one_bar(t: i64) -> Bar {
        make_bar("105.00", "111.00", "104.00", "110.50", t)
    }

    fn quiet_bar(t: i64) -> Bar {
        make_bar("105.00", "108.00", "104.00", "106.00", t)
    }

    #[test]
    fn rearm_after_target_covers_only_the_runner() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 20);
        let bid = oco.bracket().bracket_id().to_string();
        let old = oco.bracket().stop_broker_id().unwrap().to_string();

        let actions = oco.on_bar(&target_one_bar(1003), &snapshot(1003));
        assert_eq!(actions.len(), 1, "{actions:?}");
        assert_eq!(view.order_state(&old), Some(OrderState::Cancelled));
        let stops = resting_stops(&view, &bid, 3);
        assert_eq!(stops.len(), 1);
        assert_eq!(stops[0].remaining, qty(20));
        assert_eq!(
            Some(stops[0].broker_order_id.as_str()),
            oco.bracket().stop_broker_id()
        );
        assert_eq!(oco.bracket().stop_version(), 1);
    }

    #[test]
    fn failed_cancel_after_target_submits_nothing_and_next_bar_arms() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 21);
        let bid = oco.bracket().bracket_id().to_string();
        let old = oco.bracket().stop_broker_id().unwrap().to_string();

        flaky.fail_cancel.store(true, Ordering::SeqCst);
        let actions = oco.on_bar(&target_one_bar(1003), &snapshot(1003));
        assert!(matches!(actions[0], OcoAction::TargetFilled { .. }));
        assert!(
            matches!(actions[1], OcoAction::StopUnprotected { .. }),
            "{actions:?}"
        );
        assert_eq!(actions.len(), 2);
        assert!(oco.bracket().stop_broker_id().is_none());
        assert_eq!(oco.bracket().stale_order_ids(), std::slice::from_ref(&old));
        assert_eq!(oco.bracket().stop_version(), 0, "no second stop submitted");
        assert_eq!(resting_stops(&view, &bid, 3).len(), 1);

        flaky.fail_cancel.store(false, Ordering::SeqCst);
        let actions = oco.on_bar(&quiet_bar(1004), &snapshot(1004));
        assert!(actions.is_empty(), "{actions:?}");
        assert!(oco.bracket().stale_order_ids().is_empty());
        let stops = resting_stops(&view, &bid, 3);
        assert_eq!(stops.len(), 1);
        assert_eq!(stops[0].remaining, qty(20));
        assert_eq!(oco.bracket().stop_version(), 1);
    }

    #[test]
    fn failed_submit_after_target_reports_unprotected_and_next_bar_arms() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 22);
        let bid = oco.bracket().bracket_id().to_string();

        flaky.fail_submit.store(true, Ordering::SeqCst);
        let actions = oco.on_bar(&target_one_bar(1003), &snapshot(1003));
        assert!(
            matches!(actions.last(), Some(OcoAction::StopUnprotected { .. })),
            "{actions:?}"
        );
        assert!(oco.bracket().stop_broker_id().is_none());
        assert!(resting_stops(&view, &bid, 3).is_empty());

        // Still failing: the next bar reports it again.
        let actions = oco.on_bar(&quiet_bar(1004), &snapshot(1004));
        assert!(matches!(
            actions.as_slice(),
            [OcoAction::StopUnprotected { .. }]
        ));

        flaky.fail_submit.store(false, Ordering::SeqCst);
        let actions = oco.on_bar(&quiet_bar(1005), &snapshot(1005));
        assert!(actions.is_empty(), "{actions:?}");
        assert_eq!(resting_stops(&view, &bid, 3).len(), 1);
        assert!(oco.bracket().stop_broker_id().is_some());
    }

    #[test]
    fn trail_arms_a_missing_stop_first() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 23);
        let bid = oco.bracket().bracket_id().to_string();
        flaky.fail_submit.store(true, Ordering::SeqCst);
        let _ = oco.on_bar(&target_one_bar(1003), &snapshot(1003));
        let err = oco.trail_stop(price("98.00"), at(1004)).unwrap_err();
        assert!(matches!(err, TrailError::ReplacementRejected(_)), "{err:?}");
        flaky.fail_submit.store(false, Ordering::SeqCst);
        oco.trail_stop(price("98.00"), at(1005)).unwrap();
        let stops = resting_stops(&view, &bid, 5);
        assert_eq!(stops.len(), 1);
        assert_eq!(stops[0].remaining, qty(20));
    }

    #[test]
    fn last_target_closes_the_bracket_without_a_new_stop() {
        let (flaky, view) = armed();
        let mut plan = long_plan();
        plan.quantity = qty(15);
        let spec = plan_to_spec(&plan).unwrap();
        let mut oco = SyntheticOco::new(spec, &flaky, 24, at(1000)).unwrap();
        oco.submit_entry(at(1001)).unwrap();
        oco.on_entry_fill(price("100.00"), qty(15), at(1002))
            .unwrap();
        let bid = oco.bracket().bracket_id().to_string();
        let bar = make_bar("105.00", "121.00", "104.00", "120.50", 1003);
        let actions = oco.on_bar(&bar, &snapshot(1003));
        assert_eq!(actions.len(), 2, "{actions:?}");
        assert!(
            actions
                .iter()
                .all(|a| matches!(a, OcoAction::TargetFilled { .. }))
        );
        // The tracker keeps a fully exited bracket open; nothing is left to protect.
        assert_eq!(oco.open_qty(), Quantity::ZERO);
        assert!(oco.bracket().stop_broker_id().is_none());
        assert!(resting_stops(&view, &bid, 5).is_empty());
        assert_eq!(oco.bracket().stop_version(), 0);
    }

    #[test]
    fn reconcile_drops_stale_id_the_venue_no_longer_lists() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 25);
        let old = oco.bracket().stop_broker_id().unwrap().to_string();
        flaky.fail_cancel.store(true, Ordering::SeqCst);
        let _ = oco.trail_stop(price("98.00"), at(1003)).unwrap_err();
        assert_eq!(oco.bracket().stale_order_ids(), std::slice::from_ref(&old));
        // The venue cancelled it meanwhile.
        view.cancel_order(&old, at(1004)).unwrap();
        flaky.fail_cancel.store(false, Ordering::SeqCst);

        let report = oco.reconcile(at(1005)).unwrap();
        assert_eq!(report.dropped_stale, 1);
        assert_eq!(report.cancelled_orphans, 0);
        assert!(!report.rearmed);
        assert!(oco.bracket().stale_order_ids().is_empty());
    }

    #[test]
    fn reconcile_retries_listed_stale_cancel_and_keeps_it_on_failure() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 26);
        let old = oco.bracket().stop_broker_id().unwrap().to_string();
        flaky.fail_cancel.store(true, Ordering::SeqCst);
        let _ = oco.trail_stop(price("98.00"), at(1003)).unwrap_err();
        let before = oco.bracket().stale_cancel_failures();

        let report = oco.reconcile(at(1004)).unwrap();
        assert_eq!(report.dropped_stale, 0);
        assert_eq!(oco.bracket().stale_order_ids(), std::slice::from_ref(&old));
        assert_eq!(oco.bracket().stale_cancel_failures(), before + 1);

        flaky.fail_cancel.store(false, Ordering::SeqCst);
        let report = oco.reconcile(at(1005)).unwrap();
        assert_eq!(report.dropped_stale, 1);
        assert_eq!(view.order_state(&old), Some(OrderState::Cancelled));
        assert!(oco.bracket().stale_order_ids().is_empty());
    }

    #[test]
    fn reconcile_cancels_an_orphan_stop_from_a_lost_ack() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 27);
        let bid = oco.bracket().bracket_id().to_string();
        let current = oco.bracket().stop_broker_id().unwrap().to_string();

        // The venue cannot list its orders, so the lost-ack replacement is not adopted.
        flaky.ghost_submit.store(true, Ordering::SeqCst);
        flaky.fail_open.store(true, Ordering::SeqCst);
        let err = oco.trail_stop(price("98.00"), at(1003)).unwrap_err();
        assert!(matches!(err, TrailError::ReplacementRejected(_)), "{err:?}");
        flaky.ghost_submit.store(false, Ordering::SeqCst);
        flaky.fail_open.store(false, Ordering::SeqCst);
        assert_eq!(resting_stops(&view, &bid, 3).len(), 2, "orphan rests");

        let report = oco.reconcile(at(1004)).unwrap();
        assert_eq!(report.cancelled_orphans, 1);
        let stops = resting_stops(&view, &bid, 3);
        assert_eq!(stops.len(), 1);
        assert_eq!(stops[0].broker_order_id, current);
    }

    /// The first stop's ack is lost while no other stop rests: the next bar finds it
    /// at the venue and adopts it instead of adding a second stop.
    #[test]
    fn a_stop_whose_ack_was_lost_is_adopted_not_duplicated() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 28);
        let bid = oco.bracket().bracket_id().to_string();
        // A target fill re-arms the stop; that submit rests but its ack is lost.
        flaky.ghost_submit.store(true, Ordering::SeqCst);
        let actions = oco.on_bar(
            &make_bar("105.00", "111.00", "104.00", "110.50", 1003),
            &snapshot(1003),
        );
        flaky.ghost_submit.store(false, Ordering::SeqCst);
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, OcoAction::StopUnprotected { .. })),
            "{actions:?}"
        );
        assert!(oco.bracket().stop_broker_id().is_none());
        assert_eq!(
            resting_stops(&view, &bid, 5).len(),
            1,
            "the lost-ack stop rests"
        );

        oco.on_bar(
            &make_bar("106.00", "107.00", "105.00", "106.50", 1004),
            &snapshot(1004),
        );
        let stops = resting_stops(&view, &bid, 5);
        assert_eq!(stops.len(), 1, "adopted, not duplicated");
        assert_eq!(
            oco.bracket().stop_broker_id(),
            Some(stops[0].broker_order_id.as_str())
        );
    }

    #[test]
    fn reconcile_flags_a_vanished_stop_and_does_not_rearm() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 28);
        let bid = oco.bracket().bracket_id().to_string();
        let current = oco.bracket().stop_broker_id().unwrap().to_string();
        view.cancel_order(&current, at(1003)).unwrap();

        let report = oco.reconcile(at(1004)).unwrap();
        assert!(report.stop_missing);
        assert!(!report.rearmed);
        assert!(oco.bracket().stop_missing());
        assert!(oco.bracket().stop_broker_id().is_none());
        assert!(resting_stops(&view, &bid, 3).is_empty());

        // A later bar and a trail refuse to arm while it is unresolved.
        let actions = oco.on_bar(&quiet_bar(1005), &snapshot(1005));
        assert_eq!(
            actions,
            vec![OcoAction::StopUnprotected {
                reason: "stop missing at the venue; resolve it first".into()
            }]
        );
        let err = oco.trail_stop(price("98.00"), at(1006)).unwrap_err();
        assert!(matches!(err, TrailError::ReplacementRejected(_)), "{err:?}");
        assert!(resting_stops(&view, &bid, 5).is_empty());
        // Reconciling again keeps the flag.
        assert!(oco.reconcile(at(1007)).unwrap().stop_missing);
    }

    #[test]
    fn resolve_missing_stop_with_a_fill_closes_the_bracket() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 30);
        let bid = oco.bracket().bracket_id().to_string();
        let current = oco.bracket().stop_broker_id().unwrap().to_string();
        let target_ids: Vec<String> = oco
            .bracket()
            .target_broker_ids()
            .iter()
            .flatten()
            .cloned()
            .collect();
        view.cancel_order(&current, at(1003)).unwrap();
        assert!(oco.reconcile(at(1004)).unwrap().stop_missing);

        oco.resolve_missing_stop(Some((price("95.00"), qty(30))), at(1005))
            .unwrap();
        assert!(oco.is_closed());
        assert_eq!(oco.realized_pnl(), dec("-150.00"));
        assert!(!oco.bracket().stop_missing());
        for id in target_ids {
            assert_eq!(view.order_state(&id), Some(OrderState::Cancelled));
        }
        assert!(resting_stops(&view, &bid, 5).is_empty());
        let err = oco.resolve_missing_stop(None, at(1006)).unwrap_err();
        assert_eq!(err, OcoError::NoMissingStop);
    }

    #[test]
    fn resolve_missing_stop_with_none_rearms() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 31);
        let bid = oco.bracket().bracket_id().to_string();
        let current = oco.bracket().stop_broker_id().unwrap().to_string();
        view.cancel_order(&current, at(1003)).unwrap();
        assert!(oco.reconcile(at(1004)).unwrap().stop_missing);

        oco.resolve_missing_stop(None, at(1005)).unwrap();
        assert!(!oco.bracket().stop_missing());
        assert!(!oco.is_closed());
        let stops = resting_stops(&view, &bid, 5);
        assert_eq!(stops.len(), 1);
        assert_eq!(stops[0].remaining, qty(30));
        assert_eq!(
            oco.resolve_missing_stop(None, at(1006)).unwrap_err(),
            OcoError::NoMissingStop
        );
    }

    /// The initial stop's ack is lost: a later bar adopts it, one stop rests.
    #[test]
    fn initial_stop_with_a_lost_ack_is_adopted_by_the_next_bar() {
        let (flaky, view) = armed();
        let spec = plan_to_spec(&long_plan()).unwrap();
        let mut oco = SyntheticOco::new(spec, &flaky, 32, at(1000)).unwrap();
        oco.submit_entry(at(1001)).unwrap();
        let bid = oco.bracket().bracket_id().to_string();
        flaky.ghost_submit.store(true, Ordering::SeqCst);
        let err = oco
            .on_entry_fill(price("100.00"), qty(30), at(1002))
            .unwrap_err();
        assert!(matches!(err, OcoError::Broker { .. }), "{err:?}");
        flaky.ghost_submit.store(false, Ordering::SeqCst);
        assert_eq!(resting_stops(&view, &bid, 3).len(), 1);

        oco.on_bar(&quiet_bar(1003), &snapshot(1003));
        let stops = resting_stops(&view, &bid, 3);
        assert_eq!(stops.len(), 1, "adopted, not duplicated");
        assert_eq!(
            oco.bracket().stop_broker_id(),
            Some(stops[0].broker_order_id.as_str())
        );
        assert_eq!(oco.bracket().stop_version(), 0);
    }

    /// The trail replacement's ack is lost but it rests: the trail succeeds.
    #[test]
    fn trail_replacement_with_a_lost_ack_is_adopted() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 33);
        let bid = oco.bracket().bracket_id().to_string();
        let old = oco.bracket().stop_broker_id().unwrap().to_string();
        flaky.ghost_submit.store(true, Ordering::SeqCst);
        oco.trail_stop(price("98.00"), at(1003)).unwrap();
        flaky.ghost_submit.store(false, Ordering::SeqCst);

        assert_eq!(oco.resting_stop(), price("98.00"));
        assert_eq!(oco.bracket().stop_version(), 1);
        assert_eq!(view.order_state(&old), Some(OrderState::Cancelled));
        let stops = resting_stops(&view, &bid, 3);
        assert_eq!(stops.len(), 1, "one stop at the new price");
        assert_eq!(stops[0].remaining, qty(30));
        assert_eq!(
            oco.bracket().stop_broker_id(),
            Some(stops[0].broker_order_id.as_str())
        );
    }

    #[test]
    fn last_target_with_a_failed_stop_cancel_is_flushed_by_a_later_bar() {
        let (flaky, view) = armed();
        let mut plan = long_plan();
        plan.quantity = qty(15);
        let spec = plan_to_spec(&plan).unwrap();
        let mut oco = SyntheticOco::new(spec, &flaky, 34, at(1000)).unwrap();
        oco.submit_entry(at(1001)).unwrap();
        oco.on_entry_fill(price("100.00"), qty(15), at(1002))
            .unwrap();
        let old = oco.bracket().stop_broker_id().unwrap().to_string();

        flaky.fail_cancel.store(true, Ordering::SeqCst);
        let bar = make_bar("105.00", "121.00", "104.00", "120.50", 1003);
        oco.on_bar(&bar, &snapshot(1003));
        assert_eq!(oco.open_qty(), Quantity::ZERO);
        assert_eq!(oco.bracket().stale_order_ids(), std::slice::from_ref(&old));

        flaky.fail_cancel.store(false, Ordering::SeqCst);
        oco.on_bar(&quiet_bar(1004), &snapshot(1004));
        assert!(oco.bracket().stale_order_ids().is_empty());
        assert_eq!(view.order_state(&old), Some(OrderState::Cancelled));
    }

    #[test]
    fn failed_target_cancels_on_a_stop_trigger_are_queued_and_retried_when_closed() {
        let (flaky, view) = armed();
        let mut oco = open_oco(&flaky, 35);
        let target_ids: Vec<String> = oco
            .bracket()
            .target_broker_ids()
            .iter()
            .flatten()
            .cloned()
            .collect();
        flaky.fail_cancel.store(true, Ordering::SeqCst);
        let actions = oco.on_bar(
            &make_bar("99.00", "99.50", "90.00", "91.00", 1003),
            &snapshot(1003),
        );
        assert!(matches!(actions[0], OcoAction::StopTriggered { .. }));
        assert!(oco.is_closed());
        assert_eq!(oco.bracket().stale_order_ids(), target_ids.as_slice());

        flaky.fail_cancel.store(false, Ordering::SeqCst);
        let actions = oco.on_bar(&quiet_bar(1004), &snapshot(1004));
        assert!(actions.is_empty(), "{actions:?}");
        assert!(oco.bracket().stale_order_ids().is_empty());
        for id in target_ids {
            assert_eq!(view.order_state(&id), Some(OrderState::Cancelled));
        }
    }

    #[test]
    fn unprotected_reason_after_a_failed_stop_cancel_names_the_old_stop() {
        let (flaky, _view) = armed();
        let mut oco = open_oco(&flaky, 36);
        flaky.fail_cancel.store(true, Ordering::SeqCst);
        let actions = oco.on_bar(&target_one_bar(1003), &snapshot(1003));
        match &actions[1] {
            OcoAction::StopUnprotected { reason } => {
                assert!(
                    reason.contains("old, larger stop may still rest"),
                    "{reason}"
                );
            }
            other => panic!("expected StopUnprotected, got {other:?}"),
        }
    }

    #[test]
    fn stop_crossed_with_no_stop_at_the_venue_leaves_the_bracket_open() {
        let (flaky, _view) = armed();
        let mut oco = open_oco(&flaky, 37);
        flaky.fail_submit.store(true, Ordering::SeqCst);
        oco.on_bar(&target_one_bar(1003), &snapshot(1003));
        assert!(oco.bracket().stop_broker_id().is_none());
        assert_eq!(oco.realized_pnl(), dec("100.00"));

        let actions = oco.on_bar(
            &make_bar("99.00", "99.50", "90.00", "91.00", 1004),
            &snapshot(1004),
        );
        assert_eq!(
            actions.last(),
            Some(&OcoAction::StopUnprotected {
                reason: "stop price crossed with no stop at the venue".into()
            })
        );
        assert!(
            !actions
                .iter()
                .any(|a| matches!(a, OcoAction::StopTriggered { .. }))
        );
        assert!(!oco.is_closed());
        assert_eq!(oco.open_qty(), qty(20));
        assert_eq!(oco.realized_pnl(), dec("100.00"), "no P&L accrued");
    }

    #[test]
    fn reconcile_errs_and_changes_nothing_when_open_orders_fail() {
        let (flaky, _view) = armed();
        let mut oco = open_oco(&flaky, 29);
        flaky.fail_cancel.store(true, Ordering::SeqCst);
        let _ = oco.trail_stop(price("98.00"), at(1003)).unwrap_err();
        let stop = oco.bracket().stop_broker_id().map(str::to_string);
        let stale = oco.bracket().stale_order_ids().to_vec();
        let failures = oco.bracket().stale_cancel_failures();
        flaky.fail_open.store(true, Ordering::SeqCst);
        flaky.fail_cancel.store(false, Ordering::SeqCst);

        let err = oco.reconcile(at(1004)).unwrap_err();
        assert!(matches!(err, OcoError::OpenOrdersUnavailable(_)), "{err:?}");
        assert_eq!(oco.bracket().stop_broker_id().map(str::to_string), stop);
        assert_eq!(oco.bracket().stale_order_ids(), stale.as_slice());
        assert_eq!(oco.bracket().stale_cancel_failures(), failures);
    }

    /// Deterministic stand-in for a property test (`proptest` is not a
    /// dev-dependency): many pseudo-random sequences of bars, trails, injected
    /// failures and reconciles.
    #[test]
    fn random_sequences_never_leave_two_unexplained_stops_and_reconcile_heals() {
        for case in 0..150u64 {
            let (flaky, view) = armed();
            let mut oco = open_oco(&flaky, 1_000 + u128::from(case));
            let bid = oco.bracket().bracket_id().to_string();
            let mut x = case.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            // A lost ack or a failing cancel was injected since the last
            // successful failure-free reconcile: one stop may be unexplained.
            let mut uncertain = false;
            let mut t = 2000i64;
            let mut trail = 95i64;
            for _ in 0..40 {
                x = x
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                t += 1;
                if flaky.ghost_submit.load(Ordering::SeqCst)
                    || flaky.fail_cancel.load(Ordering::SeqCst)
                {
                    uncertain = true;
                }
                // Two versions per operation (a failed submit burns one) plus the initial.
                let scan = 100;
                match (x >> 33) % 14 {
                    0 | 1 => {
                        oco.on_bar(&quiet_bar(t), &snapshot(t));
                    }
                    2 => {
                        oco.on_bar(&target_one_bar(t), &snapshot(t));
                    }
                    3 => {
                        oco.on_bar(
                            &make_bar("105.00", "121.00", "104.00", "120.00", t),
                            &snapshot(t),
                        );
                    }
                    4 if (x >> 40) % 4 == 0 => {
                        oco.on_bar(
                            &make_bar("99.00", "99.50", "90.00", "91.00", t),
                            &snapshot(t),
                        );
                    }
                    4 => {
                        oco.on_bar(&quiet_bar(t), &snapshot(t));
                    }
                    5 | 6 => {
                        trail = (trail + 1).min(99);
                        let _ = oco.trail_stop(price(&format!("{trail}.00")), at(t));
                    }
                    7 => {
                        let v = flaky.fail_submit.load(Ordering::SeqCst);
                        flaky.fail_submit.store(!v, Ordering::SeqCst);
                    }
                    8 => {
                        let v = flaky.fail_cancel.load(Ordering::SeqCst);
                        flaky.fail_cancel.store(!v, Ordering::SeqCst);
                    }
                    // A lost ack and a failing listing are never injected together: the
                    // driver then cannot adopt the lost order, and each repeat orphans one
                    // more stop (only reconcile cleans them), so no fixed bound holds.
                    9 => {
                        let v = flaky.ghost_submit.load(Ordering::SeqCst);
                        let blocked = flaky.fail_open.load(Ordering::SeqCst);
                        flaky.ghost_submit.store(!v && !blocked, Ordering::SeqCst);
                    }
                    10 => {
                        let v = flaky.fail_open.load(Ordering::SeqCst);
                        let blocked = flaky.ghost_submit.load(Ordering::SeqCst);
                        flaky.fail_open.store(!v && !blocked, Ordering::SeqCst);
                    }
                    11 => {
                        // Reconcile under whatever failures are injected; an
                        // error just continues.
                        let _ = oco.reconcile(at(t));
                    }
                    _ => {
                        for flag in [
                            &flaky.fail_submit,
                            &flaky.fail_cancel,
                            &flaky.ghost_submit,
                            &flaky.fail_open,
                        ] {
                            flag.store(false, Ordering::SeqCst);
                        }
                        let report = oco.reconcile(at(t)).expect("failure-free reconcile");
                        if report.stop_missing {
                            oco.resolve_missing_stop(None, at(t))
                                .expect("resolve a missing stop");
                        }
                        assert!(!oco.bracket().stop_missing(), "case {case}");
                        uncertain = false;
                        let stops = resting_stops(&view, &bid, scan);
                        if oco.is_closed() || oco.open_qty() == Quantity::ZERO {
                            assert!(stops.is_empty(), "case {case}: closed with stops");
                        } else {
                            assert_eq!(stops.len(), 1, "case {case}: one stop after reconcile");
                            assert_eq!(stops[0].remaining, oco.open_qty(), "case {case}");
                        }
                    }
                }
                let stops = resting_stops(&view, &bid, scan);
                let allowed = 1 + oco.bracket().stale_order_ids().len() + usize::from(uncertain);
                assert!(
                    stops.len() <= allowed,
                    "case {case}: {} stops rest, {allowed} explained",
                    stops.len()
                );
            }
        }
    }
}

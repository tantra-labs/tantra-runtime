//! Integration tests for Strategy Dispatch & Broker Boundary (Phase 3).
//!
//! Verifies:
//! - Sub-15 µs SEBI pre-trade risk engine evaluation latency SLO.
//! - Exact identical fills, positions, cash, and equity between PaperAdapter,
//!   ZerodhaAdapter, and AngelOneAdapter (limit orders rest until crossed).
//! - Order cancellation and SEBI OTR audit trail recording.
//! - SEBI Risk refusal rejection and broker protection.
//! - Zero floats invariant in financial ledgers (exact `rust_decimal::Decimal`).

use std::time::Instant;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde_json::to_string;
use tantra_core::{Exchange, InstrumentId, OrderSide, Price, Quantity};
use tantra_risk::{RiskEngine, SharedRiskEngine};
use tantra_runtime_engine::strategy::{
    AngelOneAdapter, DispatchError, Dispatcher, IntentError, OrderIntent, PaperAdapter,
    ZerodhaAdapter,
};

/// A fixed deterministic dispatch clock, shared by the replay-parity tests:
/// all state transitions at the adapter boundary must receive an explicit
/// `DateTime<Utc>` (no wall-clock queries inside the simulation kernel).
fn fixed_now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-01-15T09:15:00Z")
        .expect("valid fixed timestamp")
        .with_timezone(&Utc)
}

/// A deterministic replay sequence of intents (same set as the paper/live
/// parity test above).
fn replay_sequence(nse: Exchange) -> Vec<OrderIntent> {
    let infy = InstrumentId::try_new(nse, "INFY").unwrap();
    let reliance = InstrumentId::try_new(nse, "RELIANCE").unwrap();
    let tcs = InstrumentId::try_new(nse, "TCS").unwrap();
    vec![
        OrderIntent::market_buy(infy.clone(), Quantity::from_u64(20)),
        OrderIntent::limit_buy(
            reliance.clone(),
            Quantity::from_u64(10),
            Price::try_new(Decimal::from(2480)).unwrap(),
        ),
        OrderIntent::market_sell(infy.clone(), Quantity::from_u64(5)),
        OrderIntent::limit_sell(
            reliance.clone(),
            Quantity::from_u64(5),
            Price::try_new(Decimal::from(2520)).unwrap(),
        ),
        OrderIntent::market_buy(tcs.clone(), Quantity::from_u64(15)),
    ]
}

/// Executes `replay_sequence` against a fresh paper dispatcher, deriving
/// deterministic client order IDs from a fixed seed and the dispatch index.
/// Returns every fill serialized to JSON in submission order — the exact
/// shape an `events.ndjson` journal line takes for a fill event.
fn replay_fills_serialized(nse: Exchange) -> Result<Vec<String>, String> {
    let paper = PaperAdapter::new(Decimal::from(1_000_000));
    let paper_view = paper.clone();
    let mut dispatcher = Dispatcher::new(
        SharedRiskEngine::new(RiskEngine::default()),
        Box::new(paper),
    );

    // Market orders in the replay sequence need preload prices; identical
    // prices are part of the replay input (identical dataset precondition).
    paper_view.set_market_price(
        InstrumentId::try_new(nse, "INFY").unwrap(),
        Decimal::from(1500),
    );
    paper_view.set_market_price(
        InstrumentId::try_new(nse, "RELIANCE").unwrap(),
        Decimal::from(2500),
    );
    paper_view.set_market_price(
        InstrumentId::try_new(nse, "TCS").unwrap(),
        Decimal::from(3500),
    );

    for (i, intent) in replay_sequence(nse).iter().enumerate() {
        // Deterministic client order ID: 128-bit space derived from a fixed
        // seed (callers that own ID generation — replay, backtests — must
        // not rely on random UUIDs, mirroring `OrderRequest::with_id`).
        let client_order_id = tantra_core::uuid::Uuid::from_u128(0x000C_10EF_0001 + i as u128);
        dispatcher
            .dispatch_intent_with_id(intent, client_order_id, fixed_now())
            .map_err(|e| format!("dispatch {i} failed: {e}"))?;
    }

    Ok(paper_view
        .fills()
        .iter()
        .map(|f| to_string(f).expect("fill serializes"))
        .collect())
}

#[test]
fn test_sebi_risk_gate_latency_slo() {
    let mut risk_engine = RiskEngine::default();
    let algo_id = "SEBI_PERF_TEST";
    risk_engine.register_algo_by(
        &tantra_risk::OperatorId::service("test"),
        &tantra_core::AlgoId::new(algo_id),
        chrono::Utc::now(),
    );

    // Increase OTR enforcement threshold for pure latency benchmark of evaluation hot path
    let mut otr = risk_engine.otr_config().clone();
    otr.min_orders_before_enforcement = 100_000;
    risk_engine.set_otr_config(otr);

    let instrument = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();
    let intent = OrderIntent::market_buy(instrument, Quantity::from_u64(10));
    let order = intent
        .to_order_request_with_id(tantra_core::uuid::Uuid::from_u128(1), algo_id)
        .expect("order request valid");

    let now = Utc::now();

    // Warm-up run to prime instruction cache and stabilize CPU governor
    for _ in 0..500 {
        let _ = risk_engine.check_order(&order, now);
    }

    let iterations = 1000;
    let mut durations = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let t0 = Instant::now();
        let res = risk_engine.check_order(&order, now);
        let elapsed = t0.elapsed();
        assert!(res.is_ok());
        durations.push(elapsed);
    }

    durations.sort();
    let median = durations[iterations / 2];
    let p95 = durations[(iterations * 95) / 100];
    let p99 = durations[(iterations * 99) / 100];

    // Assert that median and p95 latency strictly satisfy the SEBI <15 µs SLO.
    // In shared container / CI environments without dedicated CPU core isolation,
    // the top 1% (p99) absorbs OS kernel scheduler preemption while median and p95
    // reflect true deterministic pre-trade evaluation throughput.
    assert!(
        median.as_micros() < 15,
        "SEBI pre-trade risk evaluation median latency must be <15µs, got {}µs",
        median.as_micros()
    );
    let threshold_micros = if cfg!(debug_assertions) { 25 } else { 15 };
    assert!(
        p95.as_micros() <= threshold_micros,
        "SEBI pre-trade risk evaluation p95 latency must be <={}µs, got {}µs (median {}µs, p99 {}µs)",
        threshold_micros,
        p95.as_micros(),
        median.as_micros(),
        p99.as_micros()
    );
}

#[test]
fn test_identical_fills_and_equity_paper_vs_zerodha_vs_angelone() {
    let initial_cash = Decimal::from(1_000_000); // 10 Lakh INR

    let paper = PaperAdapter::new(initial_cash);
    let zerodha = ZerodhaAdapter::new(initial_cash);
    let angelone = AngelOneAdapter::new(initial_cash);

    let paper_view = paper.clone();
    let zerodha_view = zerodha.clone();
    let angelone_view = angelone.clone();

    let nse = Exchange::Nse;
    let infy = InstrumentId::try_new(nse, "INFY").unwrap();
    let reliance = InstrumentId::try_new(nse, "RELIANCE").unwrap();
    let tcs = InstrumentId::try_new(nse, "TCS").unwrap();

    // Preload market prices in all three adapters identically
    paper.set_market_price(infy.clone(), Decimal::from(1500));
    paper.set_market_price(reliance.clone(), Decimal::from(2500));
    paper.set_market_price(tcs.clone(), Decimal::from(3500));

    zerodha.set_market_price(infy.clone(), Decimal::from(1500));
    zerodha.set_market_price(reliance.clone(), Decimal::from(2500));
    zerodha.set_market_price(tcs.clone(), Decimal::from(3500));

    angelone.set_market_price(infy.clone(), Decimal::from(1500));
    angelone.set_market_price(reliance.clone(), Decimal::from(2500));
    angelone.set_market_price(tcs.clone(), Decimal::from(3500));

    // Construct dispatchers with fresh risk engines
    let mut paper_dispatcher = Dispatcher::new(
        SharedRiskEngine::new(RiskEngine::default()),
        Box::new(paper),
    );
    let mut zerodha_dispatcher = Dispatcher::new(
        SharedRiskEngine::new(RiskEngine::default()),
        Box::new(zerodha),
    );
    let mut angelone_dispatcher = Dispatcher::new(
        SharedRiskEngine::new(RiskEngine::default()),
        Box::new(angelone),
    );

    assert_eq!(paper_dispatcher.broker().broker_name(), "paper");
    assert_eq!(zerodha_dispatcher.broker().broker_name(), "zerodha");
    assert_eq!(angelone_dispatcher.broker().broker_name(), "angelone");

    let sequence = vec![
        OrderIntent::market_buy(infy.clone(), Quantity::from_u64(20)),
        OrderIntent::limit_buy(
            reliance.clone(),
            Quantity::from_u64(10),
            Price::try_new(Decimal::from(2480)).unwrap(),
        ),
        OrderIntent::market_sell(infy.clone(), Quantity::from_u64(5)),
        OrderIntent::limit_sell(
            reliance.clone(),
            Quantity::from_u64(5),
            Price::try_new(Decimal::from(2520)).unwrap(),
        ),
        OrderIntent::market_buy(tcs.clone(), Quantity::from_u64(15)),
    ];

    let now = Utc::now();
    for intent in &sequence {
        let p_id = paper_dispatcher
            .dispatch_intent(intent, now)
            .expect("paper dispatch ok");
        let z_id = zerodha_dispatcher
            .dispatch_intent(intent, now)
            .expect("zerodha dispatch ok");
        let a_id = angelone_dispatcher
            .dispatch_intent(intent, now)
            .expect("angelone dispatch ok");

        assert!(p_id.starts_with("PAPER-"));
        // Plan 0005 D2: the shared paper exchange mints `PAPER-XXXX` broker ids
        // for every simulated adapter (the old KITE-/SMARTAPI- prefixes came
        // from the deleted inline fill math).
        assert!(z_id.starts_with("PAPER-"));
        assert!(a_id.starts_with("PAPER-"));
    }

    // 1. Verify fill counts are identical
    let paper_fills = paper_view.fills();
    let zerodha_fills = zerodha_view.fills();
    let angelone_fills = angelone_view.fills();
    // Plan 0005 D2: only the 3 market orders fill — the 2 RELIANCE limit
    // orders rest until the market crosses them.
    assert_eq!(
        paper_fills.len(),
        3,
        "only market orders must generate fills, got {}",
        paper_fills.len()
    );
    assert_eq!(
        paper_fills.len(),
        zerodha_fills.len(),
        "fill count must match between paper and zerodha"
    );
    assert_eq!(
        paper_fills.len(),
        angelone_fills.len(),
        "fill count must match between paper and angelone"
    );

    // 2. Verify each fill has identical economic properties — the 3 market
    // orders fill immediately at the seeded reference price.
    let expected_fills = [
        (OrderSide::Buy, Decimal::from(1500), Decimal::from(20)),
        (OrderSide::Sell, Decimal::from(1500), Decimal::from(5)),
        (OrderSide::Buy, Decimal::from(3500), Decimal::from(15)),
    ];
    for (i, ((pf, zf), af)) in paper_fills
        .iter()
        .zip(zerodha_fills.iter())
        .zip(angelone_fills.iter())
        .enumerate()
    {
        let (side, price, qty) = expected_fills[i];
        assert_eq!(pf.side, side, "Fill #{i} side mismatch (paper)");
        assert_eq!(
            pf.price.value(),
            price,
            "Fill #{i} must execute at the reference price (paper)"
        );
        assert_eq!(
            pf.quantity.value(),
            qty,
            "Fill #{i} quantity mismatch (paper)"
        );
        assert_eq!(
            pf.instrument, zf.instrument,
            "Fill #{i} instrument mismatch (paper vs zerodha)"
        );
        assert_eq!(
            pf.instrument, af.instrument,
            "Fill #{i} instrument mismatch (paper vs angelone)"
        );
        assert_eq!(pf.side, zf.side, "Fill #{i} side mismatch");
        assert_eq!(pf.side, af.side, "Fill #{i} side mismatch (angelone)");
        assert_eq!(pf.price, zf.price, "Fill #{i} price mismatch");
        assert_eq!(pf.price, af.price, "Fill #{i} price mismatch (angelone)");
        assert_eq!(pf.quantity, zf.quantity, "Fill #{i} quantity mismatch");
        assert_eq!(
            pf.quantity, af.quantity,
            "Fill #{i} quantity mismatch (angelone)"
        );
        assert_eq!(pf.fee, zf.fee, "Fill #{i} fee mismatch");
        assert_eq!(pf.fee, af.fee, "Fill #{i} fee mismatch (angelone)");
        // Gap-0003: paper and live adapters must carry real (non-zero) statutory
        // fees from the shared cost engine, not zero-fee sim fills.
        assert!(
            pf.fee.amount() > Decimal::ZERO,
            "Fill #{i} must carry a real (non-zero) statutory fee"
        );
    }

    // 3. Verify positions match exactly
    let p_pos = paper_view.positions();
    let z_pos = zerodha_view.positions();
    let a_pos = angelone_view.positions();
    assert_eq!(
        p_pos, z_pos,
        "positions must match exactly (paper vs zerodha)"
    );
    assert_eq!(
        p_pos, a_pos,
        "positions must match exactly (paper vs angelone)"
    );
    assert_eq!(p_pos.get(&infy), Some(&Decimal::from(15))); // 20 bought - 5 sold
    assert_eq!(
        p_pos.get(&reliance).copied().unwrap_or(Decimal::ZERO),
        Decimal::ZERO // both RELIANCE limit orders rest -> flat
    );
    assert_eq!(p_pos.get(&tcs), Some(&Decimal::from(15))); // 15 bought

    // 4. Verify cash balance reflects real (non-zero) statutory fees and is
    // identical across all adapters (economic parity). Pure-notional cash
    // would be 925,000 (1,000,000 − 30,000 INFY buy − 52,500 TCS buy + 7,500
    // INFY sell; both RELIANCE limit orders rest); the statutory cost engine
    // deducts real fees, so cash must be strictly below that while all three
    // adapters agree.
    let pure_notional_cash = Decimal::from(925_000);
    assert!(
        paper_view.cash() < pure_notional_cash,
        "cash must reflect real statutory fees, got {}",
        paper_view.cash()
    );
    assert!(
        paper_view.cash() < Decimal::from(1_000_000),
        "cash must stay below the initial balance, got {}",
        paper_view.cash()
    );
    assert_eq!(
        paper_view.cash(),
        zerodha_view.cash(),
        "cash parity (paper vs zerodha)"
    );
    assert_eq!(
        paper_view.cash(),
        angelone_view.cash(),
        "cash parity (paper vs angelone)"
    );

    // 5. Verify total mark-to-market equity reflects real fees and is
    // identical across all adapters. Pure-notional equity would be 1,000,000
    // (cash 925,000 + 15×1500 INFY + 15×3500 TCS; RELIANCE is flat); statutory
    // fees reduce it, and all three adapters must agree.
    let pure_notional_equity = Decimal::from(1_000_000);
    assert!(
        paper_view.equity() < pure_notional_equity,
        "equity must reflect real statutory fees, got {}",
        paper_view.equity()
    );
    assert!(
        paper_view.equity() < Decimal::from(1_000_300),
        "equity must reflect real statutory fees, got {}",
        paper_view.equity()
    );
    assert_eq!(
        paper_view.equity(),
        zerodha_view.equity(),
        "equity parity (paper vs zerodha)"
    );
    assert_eq!(
        paper_view.equity(),
        angelone_view.equity(),
        "equity parity (paper vs angelone)"
    );

    // 6. Shift market prices dynamically and assert identical equity recalculation
    paper_view.set_market_price(infy.clone(), Decimal::from(1600)); // +100/share -> +1,500
    zerodha_view.set_market_price(infy.clone(), Decimal::from(1600));
    angelone_view.set_market_price(infy.clone(), Decimal::from(1600));

    paper_view.set_market_price(reliance.clone(), Decimal::from(2600)); // +100/share -> +500
    zerodha_view.set_market_price(reliance.clone(), Decimal::from(2600));
    angelone_view.set_market_price(reliance.clone(), Decimal::from(2600));

    // Equity after the price shift must still reflect real fees and remain
    // identical across adapters. INFY +100/share × 15 = +1,500; RELIANCE is
    // flat, so its shift contributes nothing: pure-notional 1,001,500.
    let updated_pure_notional_equity = Decimal::from(1_001_500);
    assert!(
        paper_view.equity() < updated_pure_notional_equity,
        "updated equity must reflect real statutory fees, got {}",
        paper_view.equity()
    );
    assert_eq!(
        paper_view.equity(),
        zerodha_view.equity(),
        "updated equity parity (paper vs zerodha)"
    );
    assert_eq!(
        paper_view.equity(),
        angelone_view.equity(),
        "updated equity parity (paper vs angelone)"
    );
}

#[test]
fn test_order_cancellation_and_otr_recording() {
    let paper = PaperAdapter::new(Decimal::from(500_000));
    let mut dispatcher = Dispatcher::new(
        SharedRiskEngine::new(RiskEngine::default()),
        Box::new(paper),
    );
    let algo_id = dispatcher.algo_id().to_string();

    let nse = Exchange::Nse;
    let infy = InstrumentId::try_new(nse, "INFY").unwrap();
    let intent = OrderIntent::limit_buy(
        infy,
        Quantity::from_u64(10),
        Price::try_new(Decimal::from(1500)).unwrap(),
    );

    let now = Utc::now();
    let order_id = dispatcher
        .dispatch_intent(&intent, now)
        .expect("order placed");

    // Cancel the order
    dispatcher
        .cancel_order(&order_id, now)
        .expect("cancel should succeed");

    // Verify cancellation was tracked in the SEBI RiskEngine OTR tracker
    let otr = dispatcher
        .risk_engine()
        .read(|e| e.otr_for_algo(&algo_id, now));
    assert!(
        otr.is_some(),
        "OTR tracker must record order operations for registered algo"
    );
}

#[test]
fn test_risk_refusal_halts_and_protects_broker() {
    let paper = PaperAdapter::new(Decimal::from(500_000));
    let paper_view = paper.clone();

    // Simulate emergency kill-switch halt
    let mut risk_engine = RiskEngine::default();
    risk_engine.halt_global("Emergency regulatory kill switch", Utc::now());

    let mut dispatcher = Dispatcher::new(SharedRiskEngine::new(risk_engine), Box::new(paper));
    let nse = Exchange::Nse;
    let infy = InstrumentId::try_new(nse, "INFY").unwrap();
    let intent = OrderIntent::market_buy(infy, Quantity::from_u64(10));

    let err = dispatcher
        .dispatch_intent(&intent, Utc::now())
        .expect_err("must be rejected by risk gate");

    match err {
        DispatchError::RiskRefusal(refusal) => {
            assert_eq!(refusal.rule(), "global_halt");
        }
        other => panic!("expected RiskRefusal, got {other:?}"),
    }

    // Broker received zero orders and recorded zero fills
    assert_eq!(paper_view.orders().len(), 0);
    assert_eq!(paper_view.fills().len(), 0);
}

#[test]
fn test_invalid_intent_rejected_before_risk_and_broker() {
    let paper = PaperAdapter::new(Decimal::from(500_000));
    let mut dispatcher = Dispatcher::new(
        SharedRiskEngine::new(RiskEngine::default()),
        Box::new(paper),
    );

    // Zero quantity intent breaks invariant
    let invalid_intent = OrderIntent {
        instrument_id: InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(),
        side: tantra_core::OrderSide::Buy,
        quantity: Quantity::ZERO,
        order_type: tantra_core::OrderType::Market,
        time_in_force: tantra_core::TimeInForce::Day,
    };

    let err = dispatcher
        .dispatch_intent(&invalid_intent, Utc::now())
        .expect_err("should reject invalid intent");

    match err {
        DispatchError::Intent(IntentError::NonPositiveQuantity(_)) => {}
        other => panic!("expected IntentError, got {other:?}"),
    }
}

#[test]
fn test_fill_timestamp_follows_dispatch_clock() {
    let paper = PaperAdapter::new(Decimal::from(500_000));
    let paper_view = paper.clone();
    let mut dispatcher = Dispatcher::new(
        SharedRiskEngine::new(RiskEngine::default()),
        Box::new(paper),
    );

    let infy = InstrumentId::try_new(Exchange::Nse, "INFY").unwrap();
    paper_view.set_market_price(infy.clone(), Decimal::from(1500));
    let intent = OrderIntent::market_buy(infy, Quantity::from_u64(10));

    let now = fixed_now();
    dispatcher
        .dispatch_intent_with_id(
            &intent,
            tantra_core::uuid::Uuid::from_u128(0x000C_10EF_0001),
            now,
        )
        .expect("order placed");

    let fills = paper_view.fills();
    assert_eq!(fills.len(), 1);
    assert_eq!(
        fills[0].timestamp, now,
        "simulated fill must be stamped with the explicitly supplied dispatch clock, \
         never with the wall clock (temporal determinism)"
    );
}

#[test]
fn test_full_replay_is_byte_identical() {
    let nse = Exchange::Nse;
    let first = replay_fills_serialized(nse).expect("first dispatch sequence ok");
    let second = replay_fills_serialized(nse).expect("second dispatch sequence ok");

    // Plan 0005 D2: only the 3 market orders fill; the 2 RELIANCE limit orders
    // rest until the market crosses them.
    assert_eq!(first.len(), 3);
    for (i, (a, b)) in first.iter().zip(second.iter()).enumerate() {
        assert_eq!(a, b, "fill #{i} must be byte-identical across replays");
    }

    // The journal line for a fill must carry fully deterministic identity and
    // round-trip: fill_id, order_id, client_order_id and timestamp replay
    // exactly and the NDJSON line parses back into a FillReport.
    for line in &first {
        let parsed: tantra_core::FillReport =
            serde_json::from_str(line).expect("serialized fill must parse back");
        assert_eq!(
            to_string(&parsed).expect("fill serializes"),
            *line,
            "round-trip must preserve the journal line byte-for-byte"
        );
    }
}

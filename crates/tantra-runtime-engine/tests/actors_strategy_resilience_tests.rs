//! Poison-message isolation in `StrategyActor` and lossless bar delivery in
//! `MarketDataActor` (gap 0035).

use async_trait::async_trait;
use chrono::Utc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::mpsc;

use tantra_core::*;
use tantra_runtime_engine::actors::{
    ActorStatus, MarketDataActor, MarketDataMsg, RiskMsg, Strategy, StrategyActor, StrategyMsg,
};
use tantra_runtime_engine::testing::flat_bar;

/// Panics on a poison tick (price 999), otherwise emits one order per tick.
struct Fragile;

#[async_trait]
impl Strategy for Fragile {
    fn name(&self) -> &str {
        "fragile"
    }
    fn algo_id(&self) -> &str {
        "algo-fragile"
    }
    async fn on_tick(&mut self, tick: &Tick) -> Vec<OrderRequest> {
        let price = tick.last_price().expect("ltp");
        if price == Price::from_rupees("999.00").unwrap() {
            panic!("poison tick");
        }
        vec![OrderRequest::with_id(
            tantra_core::uuid::Uuid::new_v4(),
            tick.instrument().clone(),
            OrderSide::Buy,
            OrderType::Limit(price),
            Quantity::from_u64(1),
            "algo-fragile",
        )]
    }
}

fn tick(px: &str) -> Tick {
    Tick::Ltp {
        instrument: InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap(),
        price: Price::from_rupees(px).unwrap(),
        volume: Quantity::from_u64(1),
        exchange_ts: Utc::now(),
        receive_ts: Utc::now(),
    }
}

#[tokio::test]
async fn poison_tick_is_dead_lettered_and_actor_survives() {
    let (tx, rx) = mpsc::channel(8);
    let (risk_tx, mut risk_rx) = mpsc::channel(8);
    let actor = StrategyActor::new(Fragile, rx, risk_tx);
    let dead = actor.dead_letter_counter();
    let handle = tokio::spawn(actor.run());

    tx.send(StrategyMsg::OnTick(tick("999.00"))).await.unwrap();
    tx.send(StrategyMsg::OnTick(tick("100.00"))).await.unwrap();

    // The healthy tick after the poison one still reaches the risk gate.
    let msg = tokio::time::timeout(Duration::from_secs(2), risk_rx.recv())
        .await
        .expect("order produced after poison tick")
        .expect("risk channel open");
    assert!(matches!(msg, RiskMsg::EvaluateOrder { .. }));
    drop(msg); // the actor awaits the reply; dropping it unblocks the mailbox
    assert_eq!(dead.load(Ordering::Relaxed), 1);

    tx.send(StrategyMsg::Shutdown).await.unwrap();
    assert_eq!(handle.await.unwrap(), ActorStatus::Stopped);
}

#[tokio::test]
async fn consecutive_poison_ticks_halt_the_algo() {
    let (tx, rx) = mpsc::channel(8);
    let (risk_tx, _risk_rx) = mpsc::channel(8);
    let actor = StrategyActor::new(Fragile, rx, risk_tx).with_max_consecutive_failures(2);
    let dead = actor.dead_letter_counter();
    let handle = tokio::spawn(actor.run());

    tx.send(StrategyMsg::OnTick(tick("999.00"))).await.unwrap();
    tx.send(StrategyMsg::OnTick(tick("999.00"))).await.unwrap();

    let status = handle.await.expect("actor returns, does not panic");
    assert!(matches!(status, ActorStatus::Errored(_)), "{status:?}");
    assert_eq!(dead.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn slow_strategy_loses_no_bars() {
    let (md_tx, md_rx) = mpsc::channel(64);
    let (strat_tx, mut strat_rx) = mpsc::channel(1);
    let (actor, _ticks) = MarketDataActor::new(md_rx, vec![strat_tx], 16);
    let actor = actor.with_bar_send_timeout(Duration::from_secs(2));
    let handle = tokio::spawn(actor.run());

    const N: usize = 20;
    for i in 0..N {
        md_tx
            .send(MarketDataMsg::IngestBar(flat_bar(
                "SBIN",
                100.0 + i as f64,
                i as u64,
            )))
            .await
            .unwrap();
    }

    let mut got = 0;
    while got < N {
        tokio::time::sleep(Duration::from_millis(10)).await; // slow consumer
        match tokio::time::timeout(Duration::from_secs(2), strat_rx.recv())
            .await
            .expect("bar arrives")
            .expect("channel open")
        {
            StrategyMsg::OnBar(_) => got += 1,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(got, N);
    md_tx.send(MarketDataMsg::Shutdown).await.unwrap();
    assert_eq!(handle.await.unwrap(), ActorStatus::Stopped);
}

#[tokio::test]
async fn closed_strategy_channel_is_terminal_for_the_stage() {
    let (md_tx, md_rx) = mpsc::channel(8);
    let (strat_tx, strat_rx) = mpsc::channel(1);
    drop(strat_rx);
    let (actor, _ticks) = MarketDataActor::new(md_rx, vec![strat_tx], 16);
    let handle = tokio::spawn(actor.run());

    md_tx
        .send(MarketDataMsg::IngestBar(flat_bar("SBIN", 100.0, 1)))
        .await
        .unwrap();
    let status = tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("stage stops")
        .unwrap();
    assert!(matches!(status, ActorStatus::Errored(_)), "{status:?}");
}

#[tokio::test]
async fn wedged_strategy_channel_ends_stage_errored_instead_of_hanging() {
    let (md_tx, md_rx) = mpsc::channel(8);
    // Capacity 1 and never drained: the second bar can never be delivered.
    let (strat_tx, _strat_rx) = mpsc::channel(1);
    let (actor, _ticks) = MarketDataActor::new(md_rx, vec![strat_tx], 16);
    let actor = actor.with_bar_send_timeout(Duration::from_millis(50));
    let handle = tokio::spawn(actor.run());

    for i in 0..2 {
        md_tx
            .send(MarketDataMsg::IngestBar(flat_bar("SBIN", 100.0, i)))
            .await
            .unwrap();
    }
    let status = tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("stage must not hang")
        .unwrap();
    assert!(matches!(status, ActorStatus::Errored(_)), "{status:?}");
}

#[tokio::test]
async fn passthrough_tick_to_wedged_channel_is_dropped_not_hung() {
    let (md_tx, md_rx) = mpsc::channel(8);
    let (strat_tx, _strat_rx) = mpsc::channel(1);
    let (actor, _ticks) = MarketDataActor::new(md_rx, vec![strat_tx], 16);
    let actor = actor
        .with_backpressure_policy(tantra_runtime_engine::actors::BackpressurePolicy::Passthrough)
        .with_bar_send_timeout(Duration::from_millis(50));
    let handle = tokio::spawn(actor.run());

    let inst = InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap();
    md_tx
        .send(MarketDataMsg::Subscribe(inst.clone()))
        .await
        .unwrap();
    for _ in 0..3 {
        md_tx
            .send(MarketDataMsg::IngestTick(tick("100.00")))
            .await
            .unwrap();
    }
    md_tx.send(MarketDataMsg::Shutdown).await.unwrap();
    let status = tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("stage must not hang")
        .unwrap();
    assert_eq!(status, ActorStatus::Stopped);
}

#[tokio::test]
async fn restarted_actor_keeps_subscriptions() {
    let shared: tantra_runtime_engine::actors::SharedSubscriptions = Default::default();
    let inst = InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap();

    // First incarnation subscribes, then dies.
    let (md_tx, md_rx) = mpsc::channel(8);
    let (strat_tx, _strat_rx) = mpsc::channel(8);
    let (actor, _t) = MarketDataActor::new(md_rx, vec![strat_tx], 16);
    let h = tokio::spawn(actor.with_shared_subscriptions(shared.clone()).run());
    md_tx
        .send(MarketDataMsg::Subscribe(inst.clone()))
        .await
        .unwrap();
    md_tx.send(MarketDataMsg::Shutdown).await.unwrap();
    h.await.unwrap();

    // Successor starts without any Subscribe message and still forwards ticks.
    let (md_tx, md_rx) = mpsc::channel(8);
    let (strat_tx, mut strat_rx) = mpsc::channel(8);
    let (actor, _t) = MarketDataActor::new(md_rx, vec![strat_tx], 16);
    let actor = actor
        .with_backpressure_policy(tantra_runtime_engine::actors::BackpressurePolicy::Passthrough)
        .with_shared_subscriptions(shared);
    let h = tokio::spawn(actor.run());
    md_tx
        .send(MarketDataMsg::IngestTick(tick("100.00")))
        .await
        .unwrap();
    let got = tokio::time::timeout(Duration::from_secs(2), strat_rx.recv())
        .await
        .expect("tick forwarded after restart")
        .expect("open");
    assert!(matches!(got, StrategyMsg::OnTick(_)), "{got:?}");
    md_tx.send(MarketDataMsg::Shutdown).await.unwrap();
    h.await.unwrap();
}

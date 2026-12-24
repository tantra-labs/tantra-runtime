//! The portfolio actor reports each fill's realized result to the shared risk gate and
//! rebuilds today's losses from its log after a restart.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, TimeZone, Utc};
use rust_decimal::Decimal;
use tantra_core::uuid::Uuid;
use tantra_core::{
    Currency, Exchange, FillReport, InstrumentId, Money, OrderRequest, OrderSide, OrderType, Price,
    Quantity,
};
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits, SharedRiskEngine};
use tantra_runtime_engine::actors::{LiveClock, LossReporter, PortfolioActor, PortfolioMsg};
use tantra_runtime_persistence::{Database, PortfolioEventKind, PortfolioEventStore, migrate};
use tokio::sync::{mpsc, oneshot};

fn dec(n: i64) -> Decimal {
    Decimal::from(n)
}

fn inr(n: i64) -> Money {
    Money::inr(dec(n))
}

/// 2027-01-15 06:00 UTC, which is 11:30 IST.
fn start_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2027, 1, 15, 6, 0, 0).unwrap()
}

struct Clock {
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl Clock {
    fn new() -> Self {
        Self {
            now: Arc::new(Mutex::new(start_time())),
        }
    }
    fn live(&self) -> LiveClock {
        let now = Arc::clone(&self.now);
        Arc::new(move || *now.lock().unwrap())
    }
    fn advance(&self, by: Duration) {
        let mut g = self.now.lock().unwrap();
        *g += by;
    }
}

fn gate(limits: RiskLimits) -> SharedRiskEngine {
    let risk = SharedRiskEngine::new(RiskEngine::new(limits, OtrConfig::default()));
    risk.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &tantra_core::AlgoId::new("ALGO-1"),
            chrono::Utc::now(),
        )
    });
    risk
}

fn open_gate() -> SharedRiskEngine {
    gate(RiskLimits::default())
}

fn total(risk: &SharedRiskEngine) -> Decimal {
    risk.read(|e| e.daily_loss())
}

fn by_algo(risk: &SharedRiskEngine, algo: &str) -> Decimal {
    risk.read(|e| e.daily_loss_for_algo(algo))
}

async fn db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    db
}

fn fill_at(n: u128, side: OrderSide, qty: u64, px: &str, at: DateTime<Utc>) -> FillReport {
    FillReport::new(
        format!("F{n}"),
        "B1",
        Uuid::from_u128(n),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        side,
        Price::from_rupees(px).unwrap(),
        Quantity::from_u64(qty),
        "ALGO-1",
        at,
        "default",
    )
}

fn actor(db: &Database, reporter: Option<&LossReporter>) -> PortfolioActor {
    let (_tx, rx) = mpsc::channel(8);
    let a = PortfolioActor::new(inr(10_000_000), rx)
        .with_event_log(PortfolioEventStore::new(db), "acct");
    match reporter {
        Some(r) => a.with_loss_reporter(r.clone(), "acct"),
        None => a,
    }
}

/// Buy 10 at 100 then sell 10 at 90 at `at`: a loss of 100 on the sell.
async fn losing_round_trip(a: &mut PortfolioActor, first: u128, at: DateTime<Utc>) {
    a.process_fill_logged(&fill_at(first, OrderSide::Buy, 10, "100.00", at))
        .await
        .unwrap();
    a.process_fill_logged(&fill_at(first + 1, OrderSide::Sell, 10, "90.00", at))
        .await
        .unwrap();
}

fn losses(algo: &str, n: i64) -> BTreeMap<String, Decimal> {
    BTreeMap::from([(algo.to_string(), dec(n))])
}

// ---------------------------------------------------------------------------
// Reporter.
// ---------------------------------------------------------------------------

#[test]
fn a_loss_reaches_the_total_and_the_algo() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    r.record_fill("a", "ALGO-1", inr(-100));
    assert_eq!(total(&risk), dec(100));
    assert_eq!(by_algo(&risk, "ALGO-1"), dec(100));
}

#[test]
fn a_profit_does_not_lower_a_loss() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    r.record_fill("a", "ALGO-1", inr(-100));
    r.record_fill("a", "ALGO-1", inr(250));
    r.record_fill("a", "ALGO-1", inr(0));
    assert_eq!(total(&risk), dec(100));
    assert_eq!(by_algo(&risk, "ALGO-1"), dec(100));
}

#[test]
fn two_accounts_with_one_algo_add_up_after_both_rebuild() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    r.rebuilt("a", losses("ALGO-1", 100));
    r.rebuilt("b", losses("ALGO-1", 40));
    assert_eq!(by_algo(&risk, "ALGO-1"), dec(140));
    assert_eq!(total(&risk), dec(140));
}

#[test]
fn rebuilding_twice_counts_once() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    r.rebuilt("a", losses("ALGO-1", 100));
    r.rebuilt("a", losses("ALGO-1", 100));
    assert_eq!(total(&risk), dec(100));
}

#[test]
fn rebuilt_never_lowers_what_was_recorded_live() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    r.record_fill("a", "ALGO-1", inr(-100));
    r.rebuilt("a", losses("ALGO-1", 30));
    assert_eq!(by_algo(&risk, "ALGO-1"), dec(100));
    assert_eq!(total(&risk), dec(100));
}

#[test]
fn a_live_loss_after_a_rebuild_adds_on_top() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    r.rebuilt("a", losses("ALGO-1", 100));
    r.record_fill("a", "ALGO-1", inr(-20));
    assert_eq!(by_algo(&risk, "ALGO-1"), dec(120));
}

#[test]
fn the_next_trading_day_starts_from_zero() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    r.record_fill("a", "ALGO-1", inr(-100));
    clock.advance(Duration::days(1));
    r.rebuilt("b", losses("ALGO-1", 5));
    assert_eq!(total(&risk), dec(5));
    assert_eq!(by_algo(&risk, "ALGO-1"), dec(5));
    // Account "a" lost nothing today, so a rebuild of it adds nothing from yesterday.
    r.rebuilt("a", BTreeMap::new());
    assert_eq!(total(&risk), dec(5));
}

#[test]
fn a_result_that_is_not_in_rupees_is_not_recorded() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    r.record_fill("a", "ALGO-1", Money::new(dec(-100), Currency::Usd));
    assert_eq!(total(&risk), Decimal::ZERO);
}

// ---------------------------------------------------------------------------
// Actor.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_losing_round_trip_reports_once() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    let db = db().await;
    let mut a = actor(&db, Some(&r));
    losing_round_trip(&mut a, 1, start_time()).await;
    assert_eq!(total(&risk), dec(100));
    assert_eq!(by_algo(&risk, "ALGO-1"), dec(100));
}

#[tokio::test]
async fn a_duplicate_fill_reports_nothing_more() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    let db = db().await;
    let mut a = actor(&db, Some(&r));
    losing_round_trip(&mut a, 1, start_time()).await;
    let dup = fill_at(2, OrderSide::Sell, 10, "90.00", start_time());
    assert!(a.process_fill_logged(&dup).await.is_err());
    assert_eq!(total(&risk), dec(100));
}

async fn wait_for_loss(risk: &SharedRiskEngine, want: Decimal) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while total(risk) != want {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the gate holds {}, expected {want}",
            total(risk)
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// The write reached the log but its reply was lost: the retry is a duplicate. The loss must
/// reach the gate although no further message arrives.
#[tokio::test]
async fn a_logged_loss_reaches_the_gate_without_another_message() {
    let clock = Clock::new();
    let risk = open_gate();
    let db = db().await;
    let (tx, rx) = mpsc::channel(8);
    let store = PortfolioEventStore::new(&db);
    let a = PortfolioActor::new(inr(10_000_000), rx)
        .with_event_log(store.clone(), "acct")
        .with_loss_reporter(LossReporter::new(risk.clone(), clock.live()), "acct");
    let task = tokio::spawn(a.run());
    let send = async |fill: &FillReport| {
        let (reply_to, reply) = oneshot::channel();
        let fill = Box::new(fill.clone());
        tx.send(PortfolioMsg::ProcessFill { fill, reply_to })
            .await
            .unwrap();
        reply.await.unwrap()
    };
    let buy = fill_at(1, OrderSide::Buy, 10, "100.00", start_time());
    send(&buy).await.unwrap();

    let sell = fill_at(2, OrderSide::Sell, 10, "90.00", start_time());
    let key = format!("{}:{}", sell.client_order_id, sell.fill_id);
    store
        .append("acct", PortfolioEventKind::Fill, Some(&key), &sell, None)
        .await
        .unwrap();
    assert!(send(&sell).await.is_err());
    wait_for_loss(&risk, dec(100)).await;

    tx.send(PortfolioMsg::Shutdown).await.unwrap();
    task.await.unwrap();
    assert_eq!(total(&risk), dec(100));
}

/// As the keeper does after a crash: a new actor, not rebuilt by hand, only run.
#[tokio::test]
async fn a_restarted_actor_restores_the_loss_before_any_message() {
    let clock = Clock::new();
    let db = db().await;
    losing_round_trip(&mut actor(&db, None), 1, start_time()).await;

    let risk = open_gate();
    let (tx, rx) = mpsc::channel(8);
    let a = PortfolioActor::new(inr(10_000_000), rx)
        .with_event_log(PortfolioEventStore::new(&db), "acct")
        .with_loss_reporter(LossReporter::new(risk.clone(), clock.live()), "acct");
    let task = tokio::spawn(a.run());
    wait_for_loss(&risk, dec(100)).await;
    tx.send(PortfolioMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn replay_with_a_fresh_gate_restores_todays_loss() {
    let clock = Clock::new();
    let first = open_gate();
    let r1 = LossReporter::new(first.clone(), clock.live());
    let db = db().await;
    let mut a = actor(&db, Some(&r1));
    losing_round_trip(&mut a, 1, start_time()).await;
    drop(a);

    let second = open_gate();
    let r2 = LossReporter::new(second.clone(), clock.live());
    let mut b = actor(&db, Some(&r2));
    assert_eq!(b.rebuild().await.unwrap(), 2);
    assert_eq!(total(&second), dec(100));
    assert_eq!(by_algo(&second, "ALGO-1"), dec(100));
}

#[tokio::test]
async fn replay_with_the_same_gate_does_not_double() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    let db = db().await;
    let mut a = actor(&db, Some(&r));
    losing_round_trip(&mut a, 1, start_time()).await;
    a.rebuild().await.unwrap();
    assert_eq!(total(&risk), dec(100));

    let r2 = LossReporter::new(risk.clone(), clock.live());
    let mut b = actor(&db, Some(&r2));
    b.rebuild().await.unwrap();
    assert_eq!(total(&risk), dec(100));
    assert_eq!(by_algo(&risk, "ALGO-1"), dec(100));
}

#[tokio::test]
async fn a_fill_dated_yesterday_is_not_counted_by_a_rebuild() {
    let clock = Clock::new();
    let db = db().await;
    let mut logger = actor(&db, None);
    losing_round_trip(&mut logger, 1, start_time() - Duration::days(1)).await;

    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    let mut a = actor(&db, Some(&r));
    a.rebuild().await.unwrap();
    assert_eq!(total(&risk), Decimal::ZERO);
}

#[tokio::test]
async fn a_fill_dated_tomorrow_is_counted_by_a_rebuild() {
    let clock = Clock::new();
    let db = db().await;
    let mut logger = actor(&db, None);
    losing_round_trip(&mut logger, 1, start_time() + Duration::days(1)).await;

    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    let mut a = actor(&db, Some(&r));
    a.rebuild().await.unwrap();
    assert_eq!(total(&risk), dec(100));
}

#[tokio::test]
async fn without_a_reporter_nothing_changes() {
    let clock = Clock::new();
    let risk = open_gate();
    let _r = LossReporter::new(risk.clone(), clock.live());
    let db = db().await;
    let mut a = actor(&db, None);
    losing_round_trip(&mut a, 1, start_time()).await;
    a.rebuild().await.unwrap();
    assert_eq!(total(&risk), Decimal::ZERO);
}

#[tokio::test]
async fn without_an_event_log_a_loss_is_still_reported() {
    let clock = Clock::new();
    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    let (_tx, rx) = mpsc::channel(8);
    let mut a = PortfolioActor::new(inr(10_000_000), rx).with_loss_reporter(r, "acct");
    a.process_fill(&fill_at(1, OrderSide::Buy, 10, "100.00", start_time()))
        .unwrap();
    a.process_fill(&fill_at(2, OrderSide::Sell, 10, "90.00", start_time()))
        .unwrap();
    assert_eq!(total(&risk), dec(100));
}

fn buy_order() -> OrderRequest {
    OrderRequest::with_id(
        Uuid::from_u128(99),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("100.00").unwrap()),
        Quantity::from_u64(1),
        "ALGO-1",
    )
}

#[tokio::test]
async fn the_loss_at_the_limit_stops_orders_until_the_next_day() {
    let clock = Clock::new();
    let risk = gate(RiskLimits {
        max_daily_loss: Some(dec(100)),
        ..Default::default()
    });
    let r = LossReporter::new(risk.clone(), clock.live());
    let db = db().await;
    let mut a = actor(&db, Some(&r));
    let now = start_time();
    assert!(risk.with(|e| e.check_order(&buy_order(), now).is_ok()));
    losing_round_trip(&mut a, 1, now).await;
    assert!(!risk.with(|e| e.check_order(&buy_order(), now).is_ok()));
    let next = now + Duration::days(1);
    assert!(risk.with(|e| e.check_order(&buy_order(), next).is_ok()));
}

/// A late fill dated yesterday but applied today counts today, also after a restart.
#[tokio::test]
async fn a_late_fill_applied_today_is_counted_by_a_rebuild() {
    let clock = Clock::new();
    let db = db().await;
    let first = open_gate();
    let r1 = LossReporter::new(first.clone(), clock.live());
    let mut logger = actor(&db, Some(&r1));
    losing_round_trip(&mut logger, 1, start_time() - Duration::days(1)).await;
    drop(logger);

    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    let mut a = actor(&db, Some(&r));
    a.rebuild().await.unwrap();
    assert_eq!(by_algo(&risk, "ALGO-1"), dec(100));
}

/// A fill dated and applied yesterday is not counted on the next day.
#[tokio::test]
async fn a_fill_applied_yesterday_is_not_counted_today() {
    let clock = Clock::new();
    let db = db().await;
    let yesterday = start_time() - Duration::days(1);
    let past = Clock::new();
    past.advance(Duration::days(-1));
    let r1 = LossReporter::new(open_gate(), past.live());
    let mut logger = actor(&db, Some(&r1));
    losing_round_trip(&mut logger, 1, yesterday).await;
    drop(logger);

    let risk = open_gate();
    let r = LossReporter::new(risk.clone(), clock.live());
    let mut a = actor(&db, Some(&r));
    a.rebuild().await.unwrap();
    assert_eq!(total(&risk), Decimal::ZERO);
}

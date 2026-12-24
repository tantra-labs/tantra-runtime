//! SIP (scheduled cash contribution) behaviour of `BacktestEngine`.

use std::sync::Arc;

use chrono::{DateTime, Datelike, Duration, NaiveDate, TimeZone, Utc, Weekday};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use tantra_core::{
    Bar, CashFlowEvent, CashFlowSchedule, CashFlowScheduleParts, ContributionCadence, Exchange,
    InstrumentId, Money, Price, Quantity,
};
use tantra_ledger::journal::ProductType;
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits};
use tantra_runtime_engine::backtest::{
    BacktestConfig, BacktestEngine, MarketEvent, NseTradingCalendar,
};
use tantra_runtime_engine::strategy::{OrderIntent, Strategy, StrategyContext};

const NAME: &str = "sip_buyer";

fn inst() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "INFY").unwrap()
}

/// Spends (almost) all cash on the first bar and after every contribution.
struct SipBuyer {
    last_close: Option<Decimal>,
    first_done: bool,
}

impl SipBuyer {
    fn new() -> Self {
        Self {
            last_close: None,
            first_done: false,
        }
    }

    fn buy_affordable(&self, ctx: &mut dyn StrategyContext) {
        let Some(close) = self.last_close else {
            return;
        };
        let budget = ctx.cash().amount() * Decimal::new(98, 2);
        let qty = (budget / close).floor().to_u64().unwrap_or(0);
        if qty > 0 {
            ctx.submit(OrderIntent::market_buy(inst(), Quantity::from_u64(qty)));
        }
    }
}

impl Strategy for SipBuyer {
    fn name(&self) -> &str {
        NAME
    }

    fn on_bar(
        &mut self,
        ctx: &mut dyn StrategyContext,
        bar: &Bar,
    ) -> tantra_runtime_engine::strategy::Result<()> {
        self.last_close = Some(bar.close.value());
        if !self.first_done {
            self.first_done = true;
            self.buy_affordable(ctx);
        }
        Ok(())
    }

    fn on_cashflow(
        &mut self,
        ctx: &mut dyn StrategyContext,
        _event: &CashFlowEvent,
    ) -> tantra_runtime_engine::strategy::Result<()> {
        self.buy_affordable(ctx);
        Ok(())
    }
}

fn engine(starting_cash: i64) -> BacktestEngine<SipBuyer> {
    let mut risk = RiskEngine::new(RiskLimits::default(), OtrConfig::default());
    risk.register_algo_by(
        &tantra_risk::OperatorId::service("test"),
        &tantra_core::AlgoId::new(NAME),
        chrono::Utc::now(),
    );
    let config = BacktestConfig {
        starting_cash: Decimal::from(starting_cash),
        product_type: ProductType::Delivery,
        ..Default::default()
    };
    BacktestEngine::new(
        SipBuyer::new(),
        risk,
        config,
        Arc::new(NseTradingCalendar::new()),
    )
}

fn schedule(initial: i64, installments: u16) -> CashFlowSchedule {
    CashFlowSchedule::try_new(CashFlowScheduleParts {
        initial_capital: Money::inr(Decimal::from(initial)),
        periodic_amount: Some(Money::inr(Decimal::from(10_000))),
        sizing: None,
        cadence: ContributionCadence::MonthlyIstDay { day: 5 },
        installments,
        start_date_ist: NaiveDate::from_ymd_opt(2025, 1, 1).unwrap(),
        max_installments: None,
        contribution_end_date: None,
        rebalance_after_sip: false,
    })
    .unwrap()
}

/// One bar per NSE trading day from 2025-01-02 to 2025-04-30, 09:30 IST.
/// `price(i)` gives the close of the i-th trading day.
fn bars(price: impl Fn(i64) -> Decimal) -> Vec<MarketEvent> {
    let cal = NseTradingCalendar::new();
    let mut day = NaiveDate::from_ymd_opt(2025, 1, 2).unwrap();
    let end = NaiveDate::from_ymd_opt(2025, 4, 30).unwrap();
    let mut out = Vec::new();
    let mut i = 0;
    while day <= end {
        if cal.is_trading_day(day) && !matches!(day.weekday(), Weekday::Sat | Weekday::Sun) {
            let ts: DateTime<Utc> = Utc.from_utc_datetime(&day.and_hms_opt(4, 0, 0).unwrap());
            let p = Price::try_new(price(i)).unwrap();
            out.push(MarketEvent::Bar(Bar {
                instrument: inst(),
                open: p,
                high: p,
                low: p,
                close: p,
                volume: Quantity::from_u64(1_000_000),
                timestamp: ts,
                interval: tantra_core::Timeframe::D1,
            }));
            i += 1;
        }
        day += Duration::days(1);
    }
    out
}

#[test]
fn flat_price_sip_credits_every_book() {
    let cal = NseTradingCalendar::new();
    let mut e = engine(10_000)
        .with_cashflow_schedule(schedule(10_000, 3), &cal)
        .unwrap();
    let r = e.run_events(bars(|_| Decimal::from(100)));

    assert_eq!(r.total_contributed, Decimal::from(40_000));
    assert_eq!(r.contributions.len(), 4);
    assert_eq!(r.unapplied_contributions, 0);
    assert!(
        r.net_pnl <= Decimal::ZERO,
        "only fees can lose money at a flat price"
    );

    let deposits: Vec<_> = r
        .ledger_transactions
        .iter()
        .filter(|t| t.id().starts_with("deposit-"))
        .collect();
    assert_eq!(deposits.len(), 3);
    for tx in deposits {
        let d: Decimal = tx.debits().values().copied().sum();
        let c: Decimal = tx.credits().values().copied().sum();
        assert_eq!(d, c);
        assert_eq!(d, Decimal::from(10_000));
    }
    // Initial buy plus one buy per instalment.
    assert!(r.total_trades >= 4, "trades: {}", r.total_trades);
}

#[test]
fn rising_price_gives_positive_returns() {
    let cal = NseTradingCalendar::new();
    let mut e = engine(10_000)
        .with_cashflow_schedule(schedule(10_000, 3), &cal)
        .unwrap();
    let events = bars(|i| Decimal::from(100 + i));
    let n = i64::try_from(events.len()).unwrap();
    let r = e.run_events(events);

    // ~98% invested from day one, so the time-weighted return tracks the
    // price return (first close 100, last close 100 + n - 1) less fees and
    // cash drag: positive, below the price return, and not far below it.
    let price_return = Decimal::from(n - 1) / Decimal::from(100);
    let twrr = r.twrr.expect("twrr defined");
    assert!(
        twrr > price_return / Decimal::from(2) && twrr < price_return,
        "twrr {twrr} vs price return {price_return}"
    );
    // Money-weighted and annualized over ~4 months of a strongly rising
    // market: well above the (un-annualized) time-weighted return.
    let xirr = r.xirr.expect("xirr defined");
    assert!(xirr > twrr, "xirr {xirr} vs twrr {twrr}");
}

#[test]
fn no_events_contribute_the_initial_cash_and_zero_pnl() {
    let cal = NseTradingCalendar::new();
    let r = engine(10_000).run_events(Vec::new());
    assert_eq!(r.total_contributed, Decimal::from(10_000));
    assert_eq!(r.net_pnl, Decimal::ZERO);

    let mut e = engine(10_000)
        .with_cashflow_schedule(schedule(10_000, 3), &cal)
        .unwrap();
    let r = e.run_events(Vec::new());
    assert_eq!(r.total_contributed, Decimal::from(10_000));
    assert_eq!(r.net_pnl, Decimal::ZERO);
    assert_eq!(r.unapplied_contributions, 3);
}

#[test]
fn schedule_longer_than_data_leaves_unapplied() {
    let cal = NseTradingCalendar::new();
    let mut e = engine(10_000)
        .with_cashflow_schedule(schedule(10_000, 12), &cal)
        .unwrap();
    let r = e.run_events(bars(|_| Decimal::from(100)));
    assert!(r.unapplied_contributions > 0);
    assert_eq!(r.contributions.len() - 1 + r.unapplied_contributions, 12);
}

#[test]
fn mismatched_initial_capital_is_rejected() {
    let cal = NseTradingCalendar::new();
    assert!(
        engine(10_000)
            .with_cashflow_schedule(schedule(20_000, 3), &cal)
            .is_err()
    );
}

#[test]
fn no_schedule_contributes_only_initial_cash() {
    let mut e = engine(10_000);
    let r = e.run_events(bars(|_| Decimal::from(100)));
    assert_eq!(r.total_contributed, r.initial_cash);
    assert_eq!(r.contributions.len(), 1);
    assert_eq!(r.unapplied_contributions, 0);
}

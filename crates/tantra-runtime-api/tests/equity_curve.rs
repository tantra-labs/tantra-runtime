//! Daily equity series of a backtest response (gap 0056 item 3).

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use tantra_runtime_api::{MAX_EQUITY_CURVE_POINTS, daily_equity_curve};

fn at(day: i64, hour: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_704_067_200 + day * 86_400 + hour * 3_600, 0)
        .single()
        .unwrap()
}

#[test]
fn keeps_the_last_mark_of_each_ist_session() {
    // 2024-01-01 00:00 UTC is 05:30 IST: hours 0..=18 stay on the same IST date, hour 19+ is
    // the next IST day.
    let curve = vec![
        (at(0, 1), Decimal::from(100)),
        (at(0, 10), Decimal::from(110)),
        (at(0, 20), Decimal::from(120)),
        (at(1, 3), Decimal::from(130)),
    ];
    let daily = daily_equity_curve(&curve);
    let got: Vec<(&str, Decimal)> = daily.iter().map(|p| (p.date.as_str(), p.equity)).collect();
    assert_eq!(
        got,
        vec![
            ("2024-01-01", Decimal::from(110)),
            ("2024-01-02", Decimal::from(130)),
        ]
    );
}

#[test]
fn an_empty_curve_is_empty() {
    assert!(daily_equity_curve(&[]).is_empty());
}

#[test]
fn a_long_run_is_thinned_but_keeps_both_ends() {
    let n = MAX_EQUITY_CURVE_POINTS as i64 * 3;
    let curve: Vec<_> = (0..n).map(|d| (at(d, 5), Decimal::from(d))).collect();
    let daily = daily_equity_curve(&curve);
    assert_eq!(daily.len(), MAX_EQUITY_CURVE_POINTS);
    assert_eq!(daily.first().unwrap().equity, Decimal::from(0));
    assert_eq!(daily.last().unwrap().equity, Decimal::from(n - 1));
    assert!(daily.windows(2).all(|w| w[0].date < w[1].date));
}

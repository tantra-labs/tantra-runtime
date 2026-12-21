//! Gap 0050 slice 2: `GET /portfolios/{id}/risk?range=` over in-memory daily bars.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;
use tantra_core::{
    Currency, Exchange, InstrumentId, Money, PortfolioMode, PortfolioPosition, PortfolioSource,
    PositionSide, Price, Quantity,
};
use tantra_ledger::portfolio::Product;
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, PriceType, QuoteTick, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::{
    AppState, FilePortfolioStore, PortfolioAccountRecord, PortfolioDocument, PortfolioHeldPosition,
    PortfolioRepository, api_router_with,
};
use tower::util::ServiceExt;

fn px(d: rust_decimal::Decimal) -> tantra_core::Price {
    tantra_core::Price::try_new(d).unwrap()
}

fn qty(d: rust_decimal::Decimal) -> tantra_core::Quantity {
    tantra_core::Quantity::try_new(d).unwrap()
}

const DAY: u64 = 86_400_000_000_000;
/// 2024-01-01T00:00:00Z.
const T0: u64 = 1_704_067_200_000_000_000;
/// Last of 40 daily fixture bars.
const AS_OF: &str = "2024-02-09";

fn id(sym: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, sym).unwrap()
}

fn daily(
    symbol: &str,
    base: f64,
    step: f64,
    wiggle: u64,
) -> tantra_runtime_server::market_feed::ColumnarSlice {
    let spec = BarSpecification::new(1, BarAggregation::Day, PriceType::Last);
    let mut b = ColumnarSliceBuilder::new(id(symbol), spec);
    for i in 0..40u64 {
        let c = base + step * i as f64 + ((i * 7 + wiggle) % 5) as f64;
        b.push(
            UnixNanos::from_u64(T0 + i * DAY),
            c,
            c + 1.0,
            c - 1.0,
            c,
            1000.0,
        )
        .unwrap();
    }
    b.finish().unwrap()
}

fn held(sym: &str, qty: Decimal) -> PortfolioHeldPosition {
    PortfolioHeldPosition {
        position: PortfolioPosition {
            instrument: id(sym),
            side: PositionSide::Long,
            quantity: Quantity::try_new(qty).unwrap(),
            avg_price: Price::try_new(dec!(100)).unwrap(),
            unrealized_pnl: Money::zero_inr(),
            realized_pnl: Money::zero_inr(),
        },
        product: Product::Intraday,
        group_name: None,
        tags: vec![],
        strategy_id: None,
    }
}

fn doc(syms: &[&str]) -> PortfolioDocument {
    PortfolioDocument {
        revision: 0,
        base_currency: Currency::Inr,
        accounts: vec![PortfolioAccountRecord {
            id: "main".to_owned(),
            name: "main".to_owned(),
            mode: PortfolioMode::Paper,
            source: PortfolioSource::Simulated,
            broker: None,
            currency: Currency::Inr,
            cash: Money::inr(dec!(1000)),
            leverage: Decimal::ONE,
            margin_used: Money::zero_inr(),
            margin_available: Money::zero_inr(),
            positions: syms.iter().map(|s| held(s, dec!(10))).collect(),
            greeks: None,
        }],
        trades: vec![],
        ..PortfolioDocument::default()
    }
}

async fn app(syms: &[&str]) -> (axum::Router, tempfile::TempDir) {
    let dataset = Dataset::from_slices(vec![
        daily("AAA", 100.0, 1.0, 0),
        daily("BBB", 50.0, 0.5, 2),
        daily("NIFTYBEES", 200.0, 0.8, 4),
    ])
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    FilePortfolioStore::new(dir.path())
        .put("default", "core", 0, doc(syms), chrono::Utc::now())
        .await
        .unwrap();
    let state =
        AppState::from_reader(DatasetReader::from_dataset(dataset)).with_portfolios_dir(dir.path());
    let ts = UnixNanos::from_datetime(chrono::Utc::now());
    for s in syms {
        state.live_quotes().unwrap().put_quote(QuoteTick::new(
            id(s),
            px(rust_decimal_macros::dec!(109)),
            px(rust_decimal_macros::dec!(111)),
            qty(rust_decimal_macros::dec!(1)),
            qty(rust_decimal_macros::dec!(1)),
            ts,
            ts,
        ));
    }
    (api_router_with(state), dir)
}

async fn get(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1 << 22)
        .await
        .unwrap();
    let v = serde_json::from_slice(&bytes)
        .unwrap_or_else(|e| panic!("{status} {e}: {}", String::from_utf8_lossy(&bytes)));
    (status, v)
}

fn data(v: &Value) -> &Value {
    v.get("data").unwrap_or(v)
}

fn dec_of(v: &Value) -> Decimal {
    v.as_str().unwrap().parse().unwrap()
}

fn uri(extra: &str) -> String {
    format!("/api/v2/portfolios/core/risk?as_of={AS_OF}&{extra}")
}

#[tokio::test]
async fn no_range_has_no_time_series() {
    let (app, _d) = app(&["AAA", "BBB"]).await;
    let (st, v) = get(&app, "/api/v2/portfolios/core/risk").await;
    assert_eq!(st, StatusCode::OK, "{v}");
    assert!(data(&v).get("time_series").is_none());
}

#[tokio::test]
async fn range_returns_time_series() {
    let (app, _d) = app(&["AAA", "BBB"]).await;
    let (st, v) = get(&app, &uri("range=3M")).await;
    assert_eq!(st, StatusCode::OK, "{v}");
    let ts = &data(&v)["time_series"];
    assert_eq!(ts["available"], true, "{ts}");
    assert!(ts["observation_days"].as_u64().unwrap() > 3);
    assert_eq!(ts["attribution"].as_array().unwrap().len(), 2);
    assert_eq!(ts["correlations"]["symbols"].as_array().unwrap().len(), 2);
    assert_eq!(ts["benchmark_available"], true, "{ts}");
    assert!(ts["volatility"].is_string(), "decimals are strings: {ts}");
    let sum: Decimal = ts["attribution"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| dec_of(&a["risk_share"]))
        .sum();
    assert!((sum - Decimal::ONE).abs() < dec!(0.000001), "sum {sum}");
}

#[tokio::test]
async fn invalid_range_is_422() {
    let (app, _d) = app(&["AAA", "BBB"]).await;
    let (st, _) = get(&app, &uri("range=9Y")).await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn holding_without_bars_is_excluded_with_reason() {
    let (app, _d) = app(&["AAA", "BBB", "CCC"]).await;
    let (st, v) = get(&app, &uri("range=3M")).await;
    assert_eq!(st, StatusCode::OK, "{v}");
    let ex = data(&v)["time_series"]["excluded_instruments"]
        .as_array()
        .unwrap();
    assert!(
        ex.iter().any(|e| e["instrument"]["symbol"] == "CCC"
            && e["reason"].as_str().unwrap().starts_with("no_daily_bars")),
        "{ex:?}"
    );
}

#[tokio::test]
async fn unknown_benchmark_reports_no_bars() {
    let (app, _d) = app(&["AAA", "BBB"]).await;
    let (st, v) = get(&app, &uri("range=3M&benchmark=NSE:NOPE")).await;
    assert_eq!(st, StatusCode::OK, "{v}");
    let ts = &data(&v)["time_series"];
    assert_eq!(ts["benchmark_available"], false);
    assert!(
        ts["benchmark_metrics_unavailable_reason"]
            .as_str()
            .unwrap()
            .starts_with("benchmark_no_bars"),
        "{ts}"
    );
}

#[tokio::test]
async fn series_suffix_is_stripped_for_bars() {
    let (app, _d) = app(&["AAA-EQ", "BBB"]).await;
    let (st, v) = get(&app, &uri("range=3M")).await;
    assert_eq!(st, StatusCode::OK, "{v}");
    let ts = &data(&v)["time_series"];
    assert_eq!(ts["available"], true, "{ts}");
    assert_eq!(ts["attribution"].as_array().unwrap().len(), 2);
    assert!(ts["excluded_instruments"].as_array().unwrap().is_empty());
}

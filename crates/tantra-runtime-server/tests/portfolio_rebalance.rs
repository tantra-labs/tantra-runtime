//! `POST /api/v2/portfolios/{id}/rebalance` (gap 0056 item 4): dry-run equal-weight whole-share
//! rebalance preview over live marks.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{
    Currency, Exchange, InstrumentId, Money, PortfolioMode, PortfolioPosition, PortfolioSource,
    PositionSide, Price, Quantity,
};
use tantra_ledger::portfolio::Product;
use tantra_runtime_server::market_feed::wire::{QuoteTick, UnixNanos};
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

fn id(sym: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, sym).unwrap()
}

fn held(sym: &str, side: PositionSide, qty: Decimal, avg: Decimal) -> PortfolioHeldPosition {
    PortfolioHeldPosition {
        position: PortfolioPosition {
            instrument: id(sym),
            side,
            quantity: Quantity::try_new(qty).unwrap(),
            avg_price: Price::try_new(avg).unwrap(),
            unrealized_pnl: Money::zero_inr(),
            realized_pnl: Money::zero_inr(),
        },
        product: Product::Delivery,
        group_name: None,
        tags: vec![],
        strategy_id: None,
    }
}

fn doc(positions: Vec<PortfolioHeldPosition>) -> PortfolioDocument {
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
            positions,
            greeks: None,
        }],
        trades: vec![],
        ..PortfolioDocument::default()
    }
}

fn quote(state: &AppState, sym: &str, price: Decimal) {
    let ts = UnixNanos::from_datetime(chrono::Utc::now());
    state.live_quotes().unwrap().put_quote(QuoteTick::new(
        id(sym),
        px(price),
        px(price),
        qty(dec!(1)),
        qty(dec!(1)),
        ts,
        ts,
    ));
}

async fn app(positions: Vec<PortfolioHeldPosition>) -> (axum::Router, tempfile::TempDir) {
    app_with_quotes(positions, &[("AAA", dec!(110)), ("BBB", dec!(40))]).await
}

async fn app_with_quotes(
    positions: Vec<PortfolioHeldPosition>,
    quotes: &[(&str, Decimal)],
) -> (axum::Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    FilePortfolioStore::new(dir.path())
        .put("default", "core", 0, doc(positions), chrono::Utc::now())
        .await
        .unwrap();
    let state = AppState::default().with_portfolios_dir(dir.path());
    for (sym, price) in quotes {
        quote(&state, sym, *price);
    }
    (api_router_with(state), dir)
}

async fn post(app: &axum::Router, uri: &str, body: Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn dec_of(v: &Value) -> Decimal {
    v.as_str().unwrap().parse().unwrap()
}

#[tokio::test]
async fn preview_sells_the_overweight_and_conserves_value() {
    let (app, _dir) = app(vec![
        held("AAA", PositionSide::Long, dec!(20), dec!(100)),
        held("BBB", PositionSide::Long, dec!(5), dec!(40)),
    ])
    .await;
    let (status, body) = post(&app, "/api/v2/portfolios/core/rebalance", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let d = &body["data"];
    assert_eq!(d["dry_run"], json!(true));
    // cash 1000 + AAA 20*110 + BBB 5*40 = 3400 before trades.
    assert_eq!(dec_of(&d["total_equity_before_trades"]), dec!(3400));
    assert_eq!(dec_of(&d["sip_budget"]), Decimal::ZERO);
    let sells = d["sells"].as_array().unwrap();
    let buys = d["buys"].as_array().unwrap();
    assert!(
        sells.iter().any(|l| l["instrument"] == json!(id("AAA"))),
        "{d}"
    );
    assert!(
        buys.iter().any(|l| l["instrument"] == json!(id("BBB"))),
        "{d}"
    );
    // Conservation: cash + post-trade market value + fees == equity before the trades.
    let price = |sym: &str| if sym == "AAA" { dec!(110) } else { dec!(40) };
    let value: Decimal = d["target_quantities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let sym = t["instrument"]["symbol"].as_str().unwrap();
            dec_of(&t["quantity"]) * price(sym)
        })
        .sum();
    assert_eq!(
        dec_of(&d["cash_after"]) + value + dec_of(&d["fees"]),
        dec!(3400),
        "{d}"
    );
}

#[tokio::test]
async fn preview_refuses_unmarked_shorts_and_unknown_portfolios() {
    let (app, _dir) = app(vec![held("AAA", PositionSide::Long, dec!(10), dec!(100))]).await;
    let (status, body) = post(
        &app,
        "/api/v2/portfolios/core/rebalance",
        json!({"universe": [id("AAA"), id("NOQUOTE")]}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["context"]["reason"], json!("no_mark"));

    let (status, body) = post(
        &app,
        "/api/v2/portfolios/core/rebalance",
        json!({"universe": [id("BBB")]}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("held_outside_universe")
    );

    let (status, _) = post(
        &app,
        "/api/v2/portfolios/core/rebalance",
        json!({"lots": "-1"}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _) = post(&app, "/api/v2/portfolios/nope/rebalance", json!({})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (short_app, _d2) =
        self::app(vec![held("AAA", PositionSide::Short, dec!(3), dec!(100))]).await;
    let (status, body) = post(&short_app, "/api/v2/portfolios/core/rebalance", json!({})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("short_rebalance_unsupported")
    );
}

#[tokio::test]
async fn preview_resolves_series_suffixed_holdings_against_bare_quotes() {
    let (app, _dir) = app(vec![
        held("AAA-EQ", PositionSide::Long, dec!(20), dec!(100)),
        held("BBB-EQ", PositionSide::Long, dec!(5), dec!(40)),
    ])
    .await;
    let (status, body) = post(&app, "/api/v2/portfolios/core/rebalance", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        dec_of(&body["data"]["total_equity_before_trades"]),
        dec!(3400)
    );
}

#[tokio::test]
async fn preview_prices_index_style_universe_against_bare_quotes() {
    let (app, _dir) = app(vec![held(
        "AAA-EQ",
        PositionSide::Long,
        dec!(20),
        dec!(100),
    )])
    .await;
    let (status, body) = post(
        &app,
        "/api/v2/portfolios/core/rebalance",
        json!({"universe": [
            {"exchange": "NSE", "symbol": "AAA-EQ"},
            {"exchange": "NSE", "symbol": "BBB-EQ"}
        ]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn sip_amount_is_injected_exactly_and_survives_pruning() {
    let (app, _dir) = app_with_quotes(
        vec![],
        &[("AAA", dec!(110)), ("BBB", dec!(40)), ("CCC", dec!(5000))],
    )
    .await;
    let (status, body) = post(
        &app,
        "/api/v2/portfolios/core/rebalance",
        json!({
            "universe": [id("AAA"), id("BBB"), id("CCC")],
            "sip_amount": "2000",
            "ignore_unaffordable": true,
            "sweep_residual": false,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let d = &body["data"];
    assert_eq!(d["ignored_unaffordable"], json!([id("CCC")]), "{d}");
    assert_eq!(dec_of(&d["sip_budget"]), dec!(2000));
    assert_eq!(dec_of(&d["total_equity_before_trades"]), dec!(3000));
    let price = |sym: &str| if sym == "AAA" { dec!(110) } else { dec!(40) };
    let value: Decimal = d["target_quantities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let sym = t["instrument"]["symbol"].as_str().unwrap();
            dec_of(&t["quantity"])
                * if sym == "AAA" || sym == "BBB" {
                    price(sym)
                } else {
                    Decimal::ZERO
                }
        })
        .sum();
    assert_eq!(
        dec_of(&d["cash_after"]) + value + dec_of(&d["fees"]),
        dec!(3000),
        "{d}"
    );
}

#[tokio::test]
async fn sip_amount_rejects_negative_and_combined_with_lots() {
    let (app, _dir) = app(vec![]).await;
    let (status, body) = post(
        &app,
        "/api/v2/portfolios/core/rebalance",
        json!({"sip_amount": "-1"}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("invalid_sip_amount")
    );
    let (status, body) = post(
        &app,
        "/api/v2/portfolios/core/rebalance",
        json!({"sip_amount": "100", "lots": "1"}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("sip_amount_with_lots")
    );
}

/// `ignore_unaffordable` judges a name against the equal-weight target of the whole portfolio
/// (cash + SIP + current holdings), not against new cash alone: an existing portfolio must not
/// skip a name it can afford one share of.
#[tokio::test]
async fn ignore_unaffordable_uses_total_portfolio_value() {
    let (app, _dir) = app_with_quotes(
        vec![held("AAA", PositionSide::Long, dec!(20), dec!(100))],
        &[("AAA", dec!(110)), ("BBB", dec!(40)), ("CCC", dec!(900))],
    )
    .await;
    // cash 1000 + AAA 20*110 = 3200; target 3200/3 ≈ 1066 ≥ CCC 900 (cash alone: 1000/3 ≈ 333).
    let (status, body) = post(
        &app,
        "/api/v2/portfolios/core/rebalance",
        json!({
            "universe": [id("AAA"), id("BBB"), id("CCC")],
            "ignore_unaffordable": true,
            "sweep_residual": false
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let d = &body["data"];
    assert_eq!(d["ignored_unaffordable"], json!([]), "{d}");
    let ccc = d["buys"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["instrument"] == json!(id("CCC")))
        .unwrap_or_else(|| panic!("CCC not bought: {d}"));
    assert_eq!(dec_of(&ccc["quantity"]), dec!(1));

    // A name one share of which exceeds the whole-portfolio target is still skipped.
    let (app, _dir2) = app_with_quotes(
        vec![held("AAA", PositionSide::Long, dec!(20), dec!(100))],
        &[("AAA", dec!(110)), ("BBB", dec!(40)), ("CCC", dec!(2000))],
    )
    .await;
    let (status, body) = post(
        &app,
        "/api/v2/portfolios/core/rebalance",
        json!({
            "universe": [id("AAA"), id("BBB"), id("CCC")],
            "ignore_unaffordable": true,
            "sweep_residual": false
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"]["ignored_unaffordable"],
        json!([id("CCC")]),
        "{body}"
    );
}

#[tokio::test]
async fn every_leg_carries_a_consistent_fee_breakdown() {
    let (app, _dir) = app(vec![
        held("AAA", PositionSide::Long, dec!(20), dec!(100)),
        held("BBB", PositionSide::Long, dec!(5), dec!(40)),
    ])
    .await;
    let (status, body) = post(&app, "/api/v2/portfolios/core/rebalance", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let d = &body["data"];
    let mut seen = 0;
    for leg in d["sells"]
        .as_array()
        .unwrap()
        .iter()
        .chain(d["buys"].as_array().unwrap())
    {
        let f = &leg["fee"];
        let sum: Decimal = [
            "brokerage",
            "stt",
            "exchange_charges",
            "sebi_charges",
            "stamp_duty",
            "gst",
        ]
        .iter()
        .map(|k| dec_of(&f[*k]))
        .sum();
        assert_eq!(sum, dec_of(&f["total"]), "{leg}");
        assert!(dec_of(&f["total"]) > Decimal::ZERO, "{leg}");
        seen += 1;
    }
    assert!(seen >= 2, "{d}");
    for s in d["sells"].as_array().unwrap() {
        assert_eq!(dec_of(&s["fee"]["stamp_duty"]), Decimal::ZERO, "{s}");
    }
}

#[tokio::test]
async fn every_target_carries_the_mark_the_plan_used() {
    let (app, _dir) = app(vec![
        held("AAA", PositionSide::Long, dec!(20), dec!(100)),
        held("BBB", PositionSide::Long, dec!(5), dec!(40)),
    ])
    .await;
    let (status, body) = post(&app, "/api/v2/portfolios/core/rebalance", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let d = &body["data"];
    let targets = d["target_quantities"].as_array().unwrap();
    assert!(!targets.is_empty(), "{d}");
    for t in targets {
        assert!(dec_of(&t["price"]) > Decimal::ZERO, "{t}");
    }
    // A traded name's target price is the same mark as its leg.
    for leg in d["sells"]
        .as_array()
        .unwrap()
        .iter()
        .chain(d["buys"].as_array().unwrap())
    {
        let target = targets
            .iter()
            .find(|t| t["instrument"] == leg["instrument"])
            .unwrap();
        assert_eq!(dec_of(&target["price"]), dec_of(&leg["price"]), "{leg}");
    }
}

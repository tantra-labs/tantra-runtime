//! Plan 0014 slice A3b: held/gross book builders and `/portfolios/:id/{risk,impact}`,
//! plus `/reports/concentration` over live marks.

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
    PortfolioRepository, api_router_with, held_book, signed_book, value_document,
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
        product: Product::Intraday,
        group_name: None,
        tags: vec![],
        strategy_id: None,
    }
}

fn account(
    acct: &str,
    currency: Currency,
    cash: Decimal,
    positions: Vec<PortfolioHeldPosition>,
) -> PortfolioAccountRecord {
    PortfolioAccountRecord {
        id: acct.to_owned(),
        name: acct.to_owned(),
        mode: PortfolioMode::Paper,
        source: PortfolioSource::Simulated,
        broker: None,
        currency,
        cash: Money::inr(cash),
        leverage: Decimal::ONE,
        margin_used: Money::zero_inr(),
        margin_available: Money::zero_inr(),
        positions,
        greeks: None,
    }
}

fn doc(cash: Decimal) -> PortfolioDocument {
    PortfolioDocument {
        revision: 0,
        base_currency: Currency::Inr,
        accounts: vec![
            account(
                "usd",
                Currency::Usd,
                dec!(500),
                vec![held("USDX", PositionSide::Long, dec!(1), dec!(10))],
            ),
            account(
                "main",
                Currency::Inr,
                cash,
                vec![
                    held("AAA", PositionSide::Long, dec!(10), dec!(100)),
                    held("BBB", PositionSide::Short, dec!(5), dec!(50)),
                ],
            ),
        ],
        trades: vec![],
        ..PortfolioDocument::default()
    }
}

fn marks(aaa: Decimal, bbb: Decimal) -> std::collections::BTreeMap<InstrumentId, Decimal> {
    [(id("AAA"), aaa), (id("BBB"), bbb), (id("USDX"), dec!(11))]
        .into_iter()
        .collect()
}

#[test]
fn held_book_is_signed_and_signed_book_keeps_signs() {
    let summary = value_document(&doc(dec!(1000)), &marks(dec!(110), dec!(40)));
    let book = held_book(&summary);
    assert_eq!(book.signed[&id("AAA")], dec!(1100));
    assert_eq!(book.signed[&id("BBB")], dec!(-200));
    assert!(!book.signed.contains_key(&id("USDX")), "excluded account");
    assert!(book.shorts.contains(&id("BBB")));
    assert!(!book.shorts.contains(&id("AAA")));
    assert_eq!(book.equity, dec!(1900));

    let signed = signed_book(&book);
    assert_eq!(signed.positions[&id("BBB")].amount(), dec!(-200));
    assert_eq!(signed.positions[&id("AAA")].amount(), dec!(1100));
    assert_eq!(signed.cash.amount(), dec!(1000));
}

#[test]
fn negative_cash_is_kept_in_signed_book() {
    let summary = value_document(&doc(dec!(-300)), &marks(dec!(110), dec!(40)));
    let book = held_book(&summary);
    assert_eq!(book.cash, dec!(-300));
    assert_eq!(signed_book(&book).cash.amount(), dec!(-300));
}

async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    let body = match body {
        Some(v) => {
            req = req.header("content-type", "application/json");
            Body::from(serde_json::to_vec(&v).unwrap())
        }
        None => Body::empty(),
    };
    let res = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    let value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|e| panic!("{status} {e}: {}", String::from_utf8_lossy(&bytes)));
    (status, value)
}

fn data(v: &Value) -> &Value {
    v.get("data").unwrap_or(v)
}

fn dec_of(v: &Value) -> Decimal {
    v.as_str().unwrap().parse().unwrap()
}

fn quote(state: &AppState, sym: &str, bid: Decimal, ask: Decimal) {
    let ts = UnixNanos::from_datetime(chrono::Utc::now());
    state.live_quotes().unwrap().put_quote(QuoteTick::new(
        id(sym),
        px(bid),
        px(ask),
        qty(dec!(1)),
        qty(dec!(1)),
        ts,
        ts,
    ));
}

/// An app over a file store holding portfolio `core`; AAA marks 110, BBB marks 40.
async fn app_with_core(aaa: (Decimal, Decimal)) -> (axum::Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    FilePortfolioStore::new(dir.path())
        .put("default", "core", 0, doc(dec!(1000)), chrono::Utc::now())
        .await
        .unwrap();
    let state = AppState::default().with_portfolios_dir(dir.path());
    quote(&state, "AAA", aaa.0, aaa.1);
    quote(&state, "BBB", dec!(39), dec!(41));
    (api_router_with(state), dir)
}

#[tokio::test]
async fn risk_weights_shorts_by_gross_exposure() {
    let (app, _dir) = app_with_core((dec!(109), dec!(111))).await;
    let (status, body) = call(&app, "GET", "/api/v2/portfolios/core/risk", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let d = data(&body);
    assert_eq!(dec_of(&d["gross_exposure"]), dec!(1300));
    // Gross equity is |AAA| 1100 + |BBB| 200 + cash 1000; net equity nets the short.
    assert_eq!(dec_of(&d["gross_equity"]), dec!(2300));
    assert_eq!(dec_of(&d["equity"]), dec!(1900));
    // Weights are shares of the gross invested book, so they sum to 1 (cash is not a weight).
    let sum: Decimal = d["weights"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| dec_of(&w["weight"]))
        .sum();
    assert!((sum - Decimal::ONE).abs() < dec!(0.000000001), "{sum}");
    assert_eq!(d["weights"][0]["instrument"], json!(id("AAA")));
    assert_eq!(d["weights"][1]["instrument"], json!(id("BBB")));
    assert_eq!(dec_of(&d["weights"][1]["weight"]), dec!(200) / dec!(1300));
    assert_eq!(d["short_instruments"], json!([id("BBB")]));
    assert_eq!(d["unclassified_instruments"].as_array().unwrap().len(), 2);
    assert_eq!(d["cash_clamped"], false);
}

#[tokio::test]
async fn impact_reports_delta_and_gate() {
    let (app, _dir) = app_with_core((dec!(109), dec!(111))).await;
    let buy = json!({"trades": [{"instrument": id("AAA"), "side": "BUY", "quantity": "5"}]});
    let (status, body) = call(&app, "POST", "/api/v2/portfolios/core/impact", Some(buy)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let d = data(&body);
    assert_eq!(d["gate_passed"], true, "{body}");
    let delta = &d["delta"];
    assert_eq!(
        serde_json::to_string(&delta["total_equity_before"]).unwrap(),
        serde_json::to_string(&delta["total_equity_after"]).unwrap(),
        "a priced trade swaps cash for stock"
    );

    let tight = json!({
        "trades": [{"instrument": id("AAA"), "side": "BUY", "quantity": "5"}],
        "limits": {"max_single_instrument_weight": "0.1"},
    });
    let (status, body) = call(&app, "POST", "/api/v2/portfolios/core/impact", Some(tight)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let d = data(&body);
    assert_eq!(d["gate_passed"], false, "{d}");
    assert!(!d["gate_refusal"].is_null());
}

#[tokio::test]
async fn impact_on_shorts() {
    let (app, _dir) = app_with_core((dec!(109), dec!(111))).await;
    let post = |trades: Value| {
        let app = app.clone();
        async move {
            call(
                &app,
                "POST",
                "/api/v2/portfolios/core/impact",
                Some(json!({ "trades": trades })),
            )
            .await
        }
    };
    let weight = |list: &Value, sym: &str| -> Decimal {
        list.as_array()
            .unwrap()
            .iter()
            .find(|w| w["instrument"] == json!(id(sym)))
            .map(|w| dec_of(&w["weight"]))
            .unwrap_or_default()
    };

    // Covering part of the short BBB reduces its weight; weights stay over gross exposure.
    let (status, body) =
        post(json!([{"instrument": id("BBB"), "side": "BUY", "quantity": "1"}])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let delta = &data(&body)["delta"];
    let after = &delta["instrument_weights_after"];
    let sum: Decimal = after
        .as_array()
        .unwrap()
        .iter()
        .map(|w| dec_of(&w["weight"]))
        .sum();
    assert!((sum - Decimal::ONE).abs() < dec!(0.000000001), "{sum}");
    assert!(
        weight(after, "BBB") < weight(&delta["instrument_weights_before"], "BBB"),
        "{delta}"
    );

    // Selling past the long position (100 of 10 held) opens a short.
    let (status, body) =
        post(json!([{"instrument": id("AAA"), "side": "SELL", "quantity": "100"}])).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Flip: 15 of 10 held at the 110 mark leaves AAA short 5 (-550) beside BBB short (-200),
    // so the gross book is 750; the sale proceeds keep total equity unchanged.
    let (status, body) =
        post(json!([{"instrument": id("AAA"), "side": "SELL", "quantity": "15"}])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let delta = &data(&body)["delta"];
    let before = &delta["instrument_weights_before"];
    let after = &delta["instrument_weights_after"];
    assert_eq!(weight(before, "AAA"), dec!(1100) / dec!(1300), "{delta}");
    assert_eq!(weight(after, "AAA"), dec!(550) / dec!(750), "{delta}");
    assert_eq!(weight(after, "BBB"), dec!(200) / dec!(750), "{delta}");
    assert_eq!(
        serde_json::to_string(&delta["total_equity_before"]).unwrap(),
        serde_json::to_string(&delta["total_equity_after"]).unwrap(),
        "{delta}"
    );
}

#[tokio::test]
async fn risk_long_only_book_is_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let mut d = doc(dec!(1000));
    d.accounts.retain(|a| a.id == "main");
    d.accounts[0]
        .positions
        .retain(|p| p.position.instrument == id("AAA"));
    FilePortfolioStore::new(dir.path())
        .put("default", "core", 0, d, chrono::Utc::now())
        .await
        .unwrap();
    let state = AppState::default().with_portfolios_dir(dir.path());
    quote(&state, "AAA", dec!(109), dec!(111));
    let app = api_router_with(state);
    let (status, body) = call(&app, "GET", "/api/v2/portfolios/core/risk", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let d = data(&body);
    assert_eq!(dec_of(&d["gross_exposure"]), dec!(1100));
    assert_eq!(dec_of(&d["gross_equity"]), dec!(2100));
    assert_eq!(dec_of(&d["equity"]), dec!(2100));
    assert_eq!(dec_of(&d["hhi"]), Decimal::ONE);
    assert_eq!(dec_of(&d["weights"][0]["weight"]), Decimal::ONE);
    assert_eq!(d["short_instruments"], json!([]));
    assert_eq!(d["cash_clamped"], false);
}

#[tokio::test]
async fn impact_refusals() {
    let (app, _dir) = app_with_core((dec!(109), dec!(111))).await;
    let reason = |b: &Value| {
        b.pointer("/error/context/reason")
            .or_else(|| b.pointer("/context/reason"))
            .cloned()
            .unwrap_or(Value::Null)
    };
    let nomark = json!({"trades": [{"instrument": id("ZZZ"), "side": "BUY", "quantity": "1"}]});
    let (status, body) = call(&app, "POST", "/api/v2/portfolios/core/impact", Some(nomark)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(reason(&body), "no_mark", "{body}");

    let (status, _) = call(
        &app,
        "POST",
        "/api/v2/portfolios/core/impact",
        Some(json!({"trades": []})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let any = json!({"trades": [{"instrument": id("AAA"), "side": "BUY", "quantity": "1"}]});
    let (status, _) = call(&app, "POST", "/api/v2/portfolios/nope/impact", Some(any)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = call(&app, "GET", "/api/v2/portfolios/nope/risk", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// (c) classifications: `ClassificationsProjectionReader` has no public constructor from rows
// (only `open` over parquet), so a non-empty reader cannot be built in a test without a fixture
// writer; the empty-set path is covered by `unclassified_instruments` above.

#[tokio::test]
async fn concentration_report_uses_live_marks() {
    let hhi_at = |aaa: (Decimal, Decimal)| async move {
        let dir = tempfile::tempdir().unwrap();
        FilePortfolioStore::new(dir.path())
            .put("default", "default", 0, doc(dec!(1000)), chrono::Utc::now())
            .await
            .unwrap();
        let state = AppState::default().with_portfolios_dir(dir.path());
        quote(&state, "AAA", aaa.0, aaa.1);
        quote(&state, "BBB", dec!(39), dec!(41));
        let app = api_router_with(state);
        let (status, body) = call(&app, "GET", "/api/v2/reports/concentration", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        dec_of(&data(&body)["hhi"])
    };
    let at_110 = hhi_at((dec!(109), dec!(111))).await;
    let at_200 = hhi_at((dec!(199), dec!(201))).await;
    assert!(at_110 > Decimal::ZERO);
    assert_ne!(at_110, at_200);
}

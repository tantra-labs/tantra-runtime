//! Portfolio valuation (gap 0040): the pure `value_document` and the `/portfolio` routes.

use std::collections::BTreeMap;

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
use tantra_runtime_server::market_feed::wire::{QuoteTick, UnixNanos};
use tantra_runtime_server::{
    AppState, FilePortfolioStore, PortfolioAccountRecord, PortfolioDocument, PortfolioError,
    PortfolioHeldPosition, PortfolioRepository, SqlxPortfolioStore, api_router_with,
    value_document,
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

fn held(
    sym: &str,
    side: PositionSide,
    qty: Decimal,
    avg: Decimal,
    realized: Decimal,
    product: Product,
) -> PortfolioHeldPosition {
    PortfolioHeldPosition {
        position: PortfolioPosition {
            instrument: id(sym),
            side,
            quantity: Quantity::try_new(qty).unwrap(),
            avg_price: Price::try_new(avg).unwrap(),
            unrealized_pnl: Money::zero_inr(),
            realized_pnl: Money::inr(realized),
        },
        product,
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

fn sample_doc() -> PortfolioDocument {
    PortfolioDocument {
        revision: 3,
        base_currency: Currency::Inr,
        accounts: vec![
            account(
                "b-usd",
                Currency::Usd,
                dec!(500),
                vec![held(
                    "AAPL",
                    PositionSide::Long,
                    dec!(1),
                    dec!(10),
                    dec!(7),
                    Product::Intraday,
                )],
            ),
            account(
                "a-inr",
                Currency::Inr,
                dec!(1000),
                vec![
                    held(
                        "LONG",
                        PositionSide::Long,
                        dec!(10),
                        dec!(100),
                        dec!(5),
                        Product::Intraday,
                    ),
                    held(
                        "SHORT",
                        PositionSide::Short,
                        dec!(4),
                        dec!(50),
                        dec!(-2),
                        Product::Intraday,
                    ),
                    held(
                        "HOLD",
                        PositionSide::Long,
                        dec!(2),
                        dec!(200),
                        dec!(0),
                        Product::Delivery,
                    ),
                    held(
                        "NOMARK",
                        PositionSide::Long,
                        dec!(3),
                        dec!(30),
                        dec!(0),
                        Product::Intraday,
                    ),
                ],
            ),
        ],
        trades: vec![],
        ..PortfolioDocument::default()
    }
}

fn marks() -> BTreeMap<InstrumentId, Decimal> {
    BTreeMap::from([
        (id("LONG"), dec!(110)),
        (id("SHORT"), dec!(40)),
        (id("HOLD"), dec!(210)),
        (id("AAPL"), dec!(99)),
    ])
}

#[test]
fn values_positions_holdings_and_totals() {
    let s = value_document(&sample_doc(), &marks());
    assert_eq!(s.revision, 3);
    // accounts sorted by id
    assert_eq!(s.accounts[0].account_id, "a-inr");
    assert_eq!(s.accounts[1].account_id, "b-usd");

    let long = s
        .positions
        .iter()
        .find(|p| p.instrument == id("LONG"))
        .unwrap();
    assert_eq!(long.quantity, dec!(10));
    assert_eq!(long.market_value, dec!(1100));
    assert_eq!(long.unrealized_pnl, dec!(100));

    let short = s
        .positions
        .iter()
        .find(|p| p.instrument == id("SHORT"))
        .unwrap();
    assert_eq!(short.quantity, dec!(-4));
    assert_eq!(short.market_value, dec!(-160));
    assert_eq!(short.unrealized_pnl, dec!(40));

    assert_eq!(s.holdings.len(), 1);
    assert_eq!(s.holdings[0].instrument, id("HOLD"));
    assert_eq!(s.holdings[0].market_value, dec!(420));
    assert!(!s.positions.iter().any(|p| p.instrument == id("HOLD")));

    let nomark = s
        .positions
        .iter()
        .find(|p| p.instrument == id("NOMARK"))
        .unwrap();
    assert_eq!(nomark.market_value, dec!(90));
    assert_eq!(nomark.unrealized_pnl, Decimal::ZERO);
    assert_eq!(s.unmarked_instruments, vec![id("NOMARK")]);

    // a-inr: 1100 - 160 + 420 + 90 = 1450 positions value
    assert_eq!(s.accounts[0].positions_value, dec!(1450));
    assert_eq!(s.accounts[0].equity, dec!(2450));
    // USD account present but excluded from totals
    assert_eq!(s.accounts[1].currency, Currency::Usd);
    assert_eq!(s.excluded_accounts, vec!["b-usd".to_owned()]);
    assert_eq!(s.cash, dec!(1000));
    assert_eq!(s.positions_value, dec!(1450));
    assert_eq!(s.equity, dec!(2450));
    assert_eq!(s.unrealized_pnl, dec!(160));
    assert_eq!(s.realized_pnl, dec!(3));
}

#[test]
fn zero_quantity_positions_are_skipped() {
    let mut doc = sample_doc();
    doc.accounts[1].positions.push(held(
        "ZERO",
        PositionSide::Long,
        dec!(0),
        dec!(5),
        dec!(0),
        Product::Intraday,
    ));
    let s = value_document(&doc, &marks());
    assert!(!s.positions.iter().any(|p| p.instrument == id("ZERO")));
    assert!(!s.unmarked_instruments.contains(&id("ZERO")));
}

#[test]
fn leverage_accepts_json_numbers_and_strings() {
    let mut value = serde_json::to_value(account("x", Currency::Inr, dec!(1), vec![])).unwrap();
    value["leverage"] = serde_json::json!(1.0);
    let rec: PortfolioAccountRecord = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(rec.leverage, Decimal::ONE);
    value["leverage"] = serde_json::json!(5);
    let rec: PortfolioAccountRecord = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(rec.leverage, dec!(5));
    value["leverage"] = serde_json::json!("2.5");
    let rec: PortfolioAccountRecord = serde_json::from_value(value).unwrap();
    assert_eq!(rec.leverage, dec!(2.5));
}

async fn get(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    let res = app
        .clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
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
async fn routes_serve_valued_portfolio() {
    let dir = tempfile::tempdir().unwrap();
    let store = FilePortfolioStore::new(dir.path());
    let doc = PortfolioDocument {
        revision: 0,
        base_currency: Currency::Inr,
        accounts: vec![account(
            "main",
            Currency::Inr,
            dec!(1000),
            vec![held(
                "LONG",
                PositionSide::Long,
                dec!(10),
                dec!(100),
                dec!(0),
                Product::Intraday,
            )],
        )],
        trades: vec![],
        ..PortfolioDocument::default()
    };
    store
        .put("default", "default", 0, doc, chrono::Utc::now())
        .await
        .unwrap();

    let state = AppState::default().with_portfolios_dir(dir.path());
    let ts = UnixNanos::from_datetime(chrono::Utc::now());
    state.live_quotes().unwrap().put_quote(QuoteTick::new(
        id("LONG"),
        // Non-round f64 quotes: the mark must be the exact decimal 110.1, not the binary
        // expansion of 109.1/111.1 (review finding on `Decimal::from_f64_retain`).
        px(rust_decimal_macros::dec!(109.1)),
        px(rust_decimal_macros::dec!(111.1)),
        qty(rust_decimal_macros::dec!(1)),
        qty(rust_decimal_macros::dec!(1)),
        ts,
        ts,
    ));
    let app = api_router_with(state);

    let (status, body) = get(&app, "/api/v2/portfolio").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = body.get("data").unwrap_or(&body);
    assert_eq!(dec_of(&data["equity"]), dec!(2101));
    assert_eq!(dec_of(&data["unrealized_pnl"]), dec!(101));

    let (status, body) = get(&app, "/api/v2/portfolio/positions").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _) = get(&app, "/api/v2/portfolio/accounts").await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = get(&app, "/api/v2/portfolio/holdings").await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn no_portfolios_dir_is_503() {
    let app = api_router_with(AppState::default());
    let (status, _) = get(&app, "/api/v2/portfolio").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

fn simple_doc() -> PortfolioDocument {
    PortfolioDocument {
        revision: 0,
        base_currency: Currency::Inr,
        accounts: vec![account(
            "main",
            Currency::Inr,
            dec!(1000),
            vec![held(
                "LONG",
                PositionSide::Long,
                dec!(10),
                dec!(100),
                dec!(0),
                Product::Intraday,
            )],
        )],
        trades: vec![],
        ..PortfolioDocument::default()
    }
}

#[tokio::test]
async fn file_store_round_trips_and_detects_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let store = FilePortfolioStore::new(dir.path());
    let now = chrono::Utc::now();
    let put = store
        .put("alice", "default", 0, simple_doc(), now)
        .await
        .unwrap();
    assert_eq!(put.revision, 1);
    assert_eq!(store.get("alice", "default").await.unwrap(), put);
    let err = store
        .put("alice", "default", 0, simple_doc(), now)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        PortfolioError::RevisionConflict {
            expected: 0,
            current: 1
        }
    ));
    assert!(matches!(
        store.get("../x", "default").await,
        Err(PortfolioError::InvalidUserId)
    ));
}

#[tokio::test]
async fn routes_serve_portfolio_from_sql_repository() {
    let db = tantra_runtime_persistence::Database::connect("sqlite::memory:")
        .await
        .unwrap();
    tantra_runtime_persistence::migrate(&db).await.unwrap();
    let repo = std::sync::Arc::new(SqlxPortfolioStore::new(&db));
    repo.put("default", "default", 0, simple_doc(), chrono::Utc::now())
        .await
        .unwrap();

    let state = AppState::default().with_portfolio_repository(repo);
    let ts = UnixNanos::from_datetime(chrono::Utc::now());
    state.live_quotes().unwrap().put_quote(QuoteTick::new(
        id("LONG"),
        px(rust_decimal_macros::dec!(109.1)),
        px(rust_decimal_macros::dec!(111.1)),
        qty(rust_decimal_macros::dec!(1)),
        qty(rust_decimal_macros::dec!(1)),
        ts,
        ts,
    ));
    let app = api_router_with(state);

    let (status, body) = get(&app, "/api/v2/portfolio").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = body.get("data").unwrap_or(&body);
    assert_eq!(dec_of(&data["equity"]), dec!(2101));
}

async fn send(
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
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn named_portfolio_crud_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let app = api_router_with(AppState::default().with_portfolios_dir(dir.path()));
    let body = serde_json::to_value(simple_doc()).unwrap();

    let (status, _) = get(&app, "/api/v2/portfolios/missing").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = get(&app, "/api/v2/portfolios/default").await;
    assert_eq!(status, StatusCode::OK);

    let (status, put) = send(&app, "PUT", "/api/v2/portfolios/core", Some(body.clone())).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(put.get("data").unwrap_or(&put)["revision"], 1);

    let (status, stale) = send(&app, "PUT", "/api/v2/portfolios/core", Some(body)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{stale}");

    let (status, list) = get(&app, "/api/v2/portfolios").await;
    assert_eq!(status, StatusCode::OK);
    let data = list.get("data").unwrap_or(&list);
    assert_eq!(data["portfolios"][0]["portfolio_id"], "core");
    assert_eq!(data["portfolios"][0]["revision"], 1);

    let (status, _) = get(&app, "/api/v2/portfolios/core").await;
    assert_eq!(status, StatusCode::OK);
    let (status, doc) = get(&app, "/api/v2/portfolios/core/document").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(doc.get("data").unwrap_or(&doc)["revision"], 1);

    // The singular route is the default portfolio, untouched by `core`.
    let (status, single) = get(&app, "/api/v2/portfolio").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        dec_of(&single.get("data").unwrap_or(&single)["equity"]),
        dec!(0)
    );

    let (status, _) = send(&app, "DELETE", "/api/v2/portfolios/core?revision=1", None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = get(&app, "/api/v2/portfolios/core").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(&app, "DELETE", "/api/v2/portfolios/core", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn file_store_list_maps_default_and_ignores_other_users() {
    let dir = tempfile::tempdir().unwrap();
    let store = FilePortfolioStore::new(dir.path());
    let now = chrono::Utc::now();
    store
        .put("alice", "default", 0, simple_doc(), now)
        .await
        .unwrap();
    store
        .put("alice", "core", 0, simple_doc(), now)
        .await
        .unwrap();
    store
        .put("alicex", "default", 0, simple_doc(), now)
        .await
        .unwrap();
    store
        .put("bob", "core", 0, simple_doc(), now)
        .await
        .unwrap();
    std::fs::write(dir.path().join("alice.bad.id.json"), b"{}").unwrap();
    let ids: Vec<String> = store
        .list("alice")
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.portfolio_id)
        .collect();
    assert_eq!(ids, vec!["core".to_owned(), "default".to_owned()]);
    assert!(store.list("nobody").await.unwrap().is_empty());
}

#[tokio::test]
async fn list_shows_meta_name_and_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let app = api_router_with(AppState::default().with_portfolios_dir(dir.path()));
    let mut doc = simple_doc();
    doc.meta.name = "Growth".to_owned();
    doc.meta.workspace_id = Some("ws1".to_owned());
    let body = serde_json::to_value(doc).unwrap();
    let (status, put) = send(&app, "PUT", "/api/v2/portfolios/growth", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    let (status, list) = get(&app, "/api/v2/portfolios").await;
    assert_eq!(status, StatusCode::OK);
    let data = list.get("data").unwrap_or(&list);
    assert_eq!(data["portfolios"][0]["name"], "Growth");
    assert_eq!(data["portfolios"][0]["workspace_id"], "ws1");
}

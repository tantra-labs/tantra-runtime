//! `GET /api/v2/portfolios/{id}/capital-gains` (plan 0036 phase 4).

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;
use tantra_core::{
    Currency, Exchange, FeeBreakdown, FillReport, InstrumentId, Money, OrderSide, Price, Quantity,
};
use tantra_runtime_server::{
    ApiConfig, AppState, FilePortfolioStore, PortfolioDocument, PortfolioRepository,
    api_router_with, api_router_with_config,
};
use tower::util::ServiceExt;

#[allow(clippy::too_many_arguments)]
fn trade(
    n: u128,
    side: OrderSide,
    qty: Decimal,
    price: Decimal,
    fee: Decimal,
    y: i32,
    m: u32,
    d: u32,
) -> FillReport {
    let breakdown = FeeBreakdown {
        brokerage: Money::inr(fee),
        ..FeeBreakdown::zero(Currency::Inr)
    };
    FillReport::new(
        format!("f{n}"),
        format!("o{n}"),
        uuid::Uuid::from_u128(n),
        InstrumentId::try_new(Exchange::Nse, "AAA").unwrap(),
        side,
        Price::try_new(price).unwrap(),
        Quantity::try_new(qty).unwrap(),
        "ui",
        Utc.with_ymd_and_hms(y, m, d, 0, 0, 0).unwrap(),
        "main",
    )
    .with_fee_breakdown(breakdown)
    .unwrap()
}

async fn app(trades: Vec<FillReport>) -> (axum::Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let doc = PortfolioDocument {
        revision: 0,
        trades,
        ..PortfolioDocument::default()
    };
    FilePortfolioStore::new(dir.path())
        .put("default", "core", 0, doc, chrono::Utc::now())
        .await
        .unwrap();
    let state = AppState::default().with_portfolios_dir(dir.path());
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

fn standard() -> Vec<FillReport> {
    vec![
        trade(1, OrderSide::Buy, dec!(10), dec!(100), dec!(5), 2025, 1, 10),
        trade(2, OrderSide::Sell, dec!(4), dec!(120), dec!(3), 2025, 2, 10),
        trade(3, OrderSide::Sell, dec!(6), dec!(130), dec!(4), 2026, 5, 10),
    ]
}

#[tokio::test]
async fn splits_gains_by_financial_year() {
    let (app, _dir) = app(standard()).await;
    let (status, body) = get(&app, "/api/v2/portfolios/core/capital-gains").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let d = &body["data"];
    assert_eq!(
        d["financial_years"],
        serde_json::json!(["2024-25", "2026-27"])
    );
    assert_eq!(d["year"], "2026-27");
    assert_eq!(d["fees_recorded"], true);
    // Buy fee 5 splits 4/10 and 6/10: FY25 cost 400+2, proceeds 480-3; FY27 cost 600+3, proceeds 780-4.
    let s = &d["summary"];
    assert_eq!(dec_of(&s["short_term_gain"]), Decimal::ZERO);
    assert_eq!(dec_of(&s["long_term_gain"]), dec!(173));
    assert_eq!(dec_of(&s["total_gain"]), dec!(173));
    assert_eq!(dec_of(&s["charges"]), dec!(7));
    assert_eq!(s["lot_count"], 1);
    assert_eq!(d["lots"][0]["term"], "long_term");

    let (status, body) = get(&app, "/api/v2/portfolios/core/capital-gains?fy=2024-25").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let s = &body["data"]["summary"];
    assert_eq!(dec_of(&s["short_term_gain"]), dec!(75));
    assert_eq!(dec_of(&s["total_gain"]), dec!(75));
    assert_eq!(dec_of(&s["charges"]), dec!(5));
    assert_eq!(body["data"]["lots"][0]["term"], "short_term");
}

#[tokio::test]
async fn unknown_year_is_empty_and_malformed_year_is_refused() {
    let (app, _dir) = app(standard()).await;
    let (status, body) = get(&app, "/api/v2/portfolios/core/capital-gains?fy=2020-21").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["summary"]["lot_count"], 0);
    assert_eq!(body["data"]["lots"], serde_json::json!([]));
    let (status, body) = get(&app, "/api/v2/portfolios/core/capital-gains?fy=2026").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["error"]["context"]["reason"], "invalid_financial_year",
        "{body}"
    );
}

#[tokio::test]
async fn oversold_document_is_refused() {
    let (app, _dir) = app(vec![
        trade(1, OrderSide::Buy, dec!(2), dec!(100), dec!(0), 2025, 1, 10),
        trade(2, OrderSide::Sell, dec!(5), dec!(120), dec!(0), 2025, 2, 10),
    ])
    .await;
    let (status, body) = get(&app, "/api/v2/portfolios/core/capital-gains").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["context"]["reason"], "oversold", "{body}");
}

// sha256("test") and sha256("other")
const HASH_A: &str = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
const HASH_B: &str = "d9298a10d1b0735837dc4bd85dac641b0f3cef27a47e5d53a54f2f3f5b2fcffa";

async fn get_as(app: &axum::Router, uri: &str, token: &str) -> StatusCode {
    let req = Request::builder()
        .method("GET")
        .uri(uri)
        .header("authorization", format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    app.clone().oneshot(req).await.unwrap().status()
}

#[tokio::test]
async fn another_caller_cannot_read_the_gains() {
    let dir = tempfile::tempdir().unwrap();
    let doc = PortfolioDocument {
        revision: 0,
        trades: standard(),
        ..PortfolioDocument::default()
    };
    FilePortfolioStore::new(dir.path())
        .put("alice", "core", 0, doc, chrono::Utc::now())
        .await
        .unwrap();
    let mut toml = String::new();
    for (id, hash) in [("alice", HASH_A), ("bob", HASH_B)] {
        toml.push_str(&format!(
            "[[tokens]]\ntoken_id = \"{id}\"\ntoken_hash = \"sha256:{hash}\"\n\
             scopes = [\"read\"]\nlabel = \"t\"\ncreated_at = \"2026-01-01T00:00:00Z\"\n"
        ));
    }
    let path = dir.path().join("tokens.toml");
    std::fs::write(&path, toml).unwrap();
    let mut config = ApiConfig::default();
    config.auth.tokens_file = Some(path);
    let state = AppState::default().with_portfolios_dir(dir.path());
    let app = api_router_with_config(state, &config).unwrap();

    let uri = "/api/v2/portfolios/core/capital-gains";
    assert_eq!(get_as(&app, uri, "test").await, StatusCode::OK);
    assert_eq!(get_as(&app, uri, "other").await, StatusCode::NOT_FOUND);
    let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
}

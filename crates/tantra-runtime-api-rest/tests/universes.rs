//! Integration tests for `GET /api/v2/universes` and `GET /api/v2/universes/{id}`.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::NaiveDate;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tantra_core::{Exchange, InstrumentId, Sector};
use tantra_market_store::{IndexMembershipProjection, IndexMembershipProjectionReader};
use tantra_runtime_api_rest::{
    ApiConfig, AppState, api_router, api_router_with, api_router_with_config,
};
use tower::util::ServiceExt;

fn d(y: i32, m: u32, day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, day).expect("valid date")
}

async fn get(app: Router, uri: &str) -> (StatusCode, Value) {
    let res = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| panic!("{uri}: non-JSON {:?}", String::from_utf8_lossy(&bytes)));
    (status, body)
}

fn token_toml(id: &str, plain: &str, scopes: &str) -> String {
    let hex = hex::encode(Sha256::digest(plain.as_bytes()));
    format!(
        "[[tokens]]\ntoken_id = \"{id}\"\ntoken_hash = \"sha256:{hex}\"\nscopes = [{scopes}]\nlabel = \"t\"\ncreated_at = \"2026-01-01T00:00:00Z\"\n"
    )
}

fn seeded_state() -> AppState {
    let rows = vec![
        IndexMembershipProjection {
            index_id: "nifty50".into(),
            display_name: Some("Nifty 50".into()),
            instrument: InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
            series: Some("EQ".into()),
            isin: Some("INE002A01018".into()),
            sector: Some(Sector::try_new("Energy").unwrap()),
            from_date: d(2020, 1, 1),
            to_date: None,
            weight: Some(dec!(9.4500)),
            source: "nse_csv".into(),
        },
        IndexMembershipProjection {
            index_id: "nifty50".into(),
            display_name: Some("Nifty 50".into()),
            instrument: InstrumentId::try_new(Exchange::Nse, "HDFC").unwrap(),
            series: Some("EQ".into()),
            isin: Some("INE001A01036".into()),
            sector: Some(Sector::try_new("Financial Services").unwrap()),
            from_date: d(2020, 1, 1),
            to_date: Some(d(2023, 7, 13)),
            weight: None,
            source: "nse_csv".into(),
        },
        IndexMembershipProjection {
            index_id: "nifty200_alpha30".into(),
            display_name: Some("Nifty200 Alpha 30".into()),
            instrument: InstrumentId::try_new(Exchange::Nse, "TRENT").unwrap(),
            series: Some("EQ".into()),
            isin: None,
            sector: Some(Sector::try_new("Consumer Services").unwrap()),
            from_date: d(2024, 4, 1),
            to_date: None,
            weight: Some(dec!(3.3333)),
            source: "nse_csv".into(),
        },
    ];
    AppState::default().with_universes(IndexMembershipProjectionReader::from_rows(rows))
}

#[tokio::test]
async fn universes_empty_store_returns_empty_list_and_404_detail() {
    let (status, body) = get(api_router(), "/api/v2/universes").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["api_version"], json!("v2"));
    assert_eq!(body["data"]["universes"], json!([]));

    let (status, body) = get(api_router(), "/api/v2/universes/nifty50").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["code"], json!("not_found"));
}

#[tokio::test]
async fn universes_lists_filters_and_serves_point_in_time_members() {
    let app = api_router_with(seeded_state());

    // List active universes (open intervals)
    let (status, body) = get(app.clone(), "/api/v2/universes").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let list = body["data"]["universes"].as_array().unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(list[0]["index_id"], json!("nifty200_alpha30"));
    assert_eq!(list[0]["member_count"], json!(1));
    assert_eq!(list[1]["index_id"], json!("nifty50"));
    assert_eq!(list[1]["display_name"], json!("Nifty 50"));
    assert_eq!(list[1]["member_count"], json!(1));
    assert_eq!(list[1]["has_weights"], json!(true));

    // Filter by search query
    let (status, body) = get(app.clone(), "/api/v2/universes?q=alpha&exchange=nse").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let filtered = body["data"]["universes"].as_array().unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0]["index_id"], json!("nifty200_alpha30"));

    // Point-in-time half-open boundary: 2023-07-12 includes HDFC
    let (status, body) = get(app.clone(), "/api/v2/universes/NIFTY50?as_of=2023-07-12").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["index_id"], json!("nifty50"));
    assert_eq!(body["data"]["as_of"], json!("2023-07-12"));
    assert_eq!(body["data"]["member_count"], json!(2));
    let members = body["data"]["members"].as_array().unwrap();
    assert_eq!(members[0]["symbol"], json!("HDFC"));
    assert_eq!(members[1]["symbol"], json!("RELIANCE"));
    assert_eq!(
        members[1]["instrument_id"],
        json!({"exchange": "NSE", "symbol": "RELIANCE"})
    );
    assert_eq!(members[1]["weight"], json!("9.4500"));

    // On 2023-07-13: HDFC is excluded (to_date is exclusive)
    let (status, body) = get(app.clone(), "/api/v2/universes/nifty50?as_of=2023-07-13").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["member_count"], json!(1));

    // Separator normalization: nifty200-alpha30 -> nifty200_alpha30
    let (status, body) = get(app.clone(), "/api/v2/universes/nifty200-alpha30").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["index_id"], json!("nifty200_alpha30"));
    assert_eq!(body["data"]["members"][0]["symbol"], json!("TRENT"));

    // Unknown universe -> 404
    let (status, body) = get(app, "/api/v2/universes/missing_index").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["code"], json!("not_found"));
}

#[tokio::test]
async fn universes_rejects_bad_queries_with_422() {
    let app = api_router_with(seeded_state());
    for uri in [
        "/api/v2/universes?as_of=2026-99-99",
        "/api/v2/universes?exchange=NASDAQ",
        "/api/v2/universes?unknown=1",
        "/api/v2/universes/nifty50?as_of=invalid",
        "/api/v2/universes/nifty50?unknown=1",
    ] {
        let (status, body) = get(app.clone(), uri).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{uri}: {body}");
        assert_eq!(body["error"]["code"], json!("validation_invalid_request"));
    }
}

#[tokio::test]
async fn universes_requires_read_scope_when_auth_enabled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tokens.toml");
    std::fs::write(
        &path,
        format!(
            "{}\n{}",
            token_toml("reader", "reader-secret", "\"read\""),
            token_toml("trader", "trader-secret", "\"trade\""),
        ),
    )
    .unwrap();
    let mut config = ApiConfig::default();
    config.auth.tokens_file = Some(path);
    let app = api_router_with_config(seeded_state(), &config).unwrap();

    // Unauthenticated -> 401
    let (status, _) = get(app.clone(), "/api/v2/universes").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Wrong scope -> 403
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v2/universes")
                .header("authorization", "Bearer trader-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);

    // Valid read scope -> 200
    let res = app
        .oneshot(
            Request::builder()
                .uri("/api/v2/universes")
                .header("authorization", "Bearer reader-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

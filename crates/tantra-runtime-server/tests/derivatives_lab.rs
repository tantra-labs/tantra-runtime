//! REST tests for `GET /api/v2/options/oi-timeseries` and `GET /api/v2/futures/buildup-cycle`
//! (gap 0046): query validation, fail-closed 503, tenant-agnostic read scope, capping and the
//! projections over the market-store reader ports.

use std::sync::Arc;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::OptionType;
use tantra_market_store::{
    FuturesContinuousOiReader, FuturesContinuousOiRow, IntradayChainSnapshot,
    IntradayChainStrikeRow, IntradayChainTimeseriesReader,
};
use tantra_runtime_server::{AppState, api_router_with};
use tower::util::ServiceExt;

type PortResult<T> = Result<T, tantra_core::PortError>;

fn d(y: i32, m: u32, day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, day).unwrap()
}

fn ts(day: NaiveDate, h: u32, m: u32) -> DateTime<Utc> {
    Utc.from_utc_datetime(&day.and_hms_opt(h, m, 0).unwrap())
}

fn row(
    as_of: DateTime<Utc>,
    expiry: NaiveDate,
    strike: Decimal,
    t: OptionType,
    oi: Decimal,
    chg: Decimal,
    ltp: Option<Decimal>,
) -> IntradayChainStrikeRow {
    IntradayChainStrikeRow {
        as_of,
        underlying: "NIFTY".into(),
        expiry,
        strike,
        option_type: t,
        open_interest: oi,
        oi_change: chg,
        implied_volatility: None,
        delta: None,
        gamma: None,
        theta: None,
        vega: None,
        ltp,
    }
}

fn snapshot(as_of: DateTime<Utc>, expiry: NaiveDate, ce_oi: Decimal) -> IntradayChainSnapshot {
    let mut strikes = Vec::new();
    for k in [dec!(24900), dec!(25000), dec!(25100)] {
        strikes.push(row(
            as_of,
            expiry,
            k,
            OptionType::Call,
            ce_oi,
            dec!(-10),
            Some(dec!(100)),
        ));
        strikes.push(row(
            as_of,
            expiry,
            k,
            OptionType::Put,
            dec!(2000),
            dec!(5),
            Some(dec!(90)),
        ));
    }
    IntradayChainSnapshot {
        as_of,
        underlying: "NIFTY".into(),
        expiry,
        spot: Some(dec!(25010)),
        strikes,
    }
}

struct FakeChain(Vec<IntradayChainSnapshot>);

#[async_trait]
impl IntradayChainTimeseriesReader for FakeChain {
    async fn read_intraday_chain_timeseries(
        &self,
        underlying: &str,
        expiry: NaiveDate,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
    ) -> PortResult<Vec<IntradayChainSnapshot>> {
        Ok(self
            .0
            .iter()
            .filter(|s| {
                s.underlying == underlying
                    && s.expiry == expiry
                    && from.is_none_or(|f| s.as_of >= f)
                    && to.is_none_or(|t| s.as_of <= t)
            })
            .cloned()
            .collect())
    }

    async fn list_intraday_chain_expiries(&self, _: &str) -> PortResult<Vec<NaiveDate>> {
        let mut e: Vec<_> = self.0.iter().map(|s| s.expiry).collect();
        e.sort();
        e.dedup();
        Ok(e)
    }
}

struct FakeFutures(Vec<FuturesContinuousOiRow>);

#[async_trait]
impl FuturesContinuousOiReader for FakeFutures {
    async fn read_futures_continuous_oi(
        &self,
        _: &str,
        from: Option<NaiveDate>,
        to: Option<NaiveDate>,
        limit: Option<usize>,
    ) -> PortResult<Vec<FuturesContinuousOiRow>> {
        let mut rows: Vec<_> = self
            .0
            .iter()
            .filter(|r| {
                from.is_none_or(|f| r.trade_date >= f) && to.is_none_or(|t| r.trade_date <= t)
            })
            .cloned()
            .collect();
        if let Some(l) = limit {
            let skip = rows.len().saturating_sub(l);
            rows.drain(..skip);
        }
        Ok(rows)
    }

    async fn list_futures_underlyings(&self) -> PortResult<Vec<String>> {
        let mut out: Vec<String> = self.0.iter().map(|r| r.underlying.clone()).collect();
        out.sort();
        out.dedup();
        Ok(out)
    }
}

fn fut_row(day: NaiveDate, price: Decimal, oi: Decimal) -> FuturesContinuousOiRow {
    FuturesContinuousOiRow {
        underlying: "NIFTY".into(),
        exchange: "NFO".into(),
        trade_date: day,
        near_expiry: d(2026, 12, 29),
        next_expiry: None,
        spot_close: dec!(25000),
        fut_close: dec!(25050),
        price_chg_pct: price,
        oi_contracts: dec!(1000000),
        chg_in_oi: dec!(1000),
        oi_chg_pct: oi,
        basis_pct: dec!(0.2),
        annualized_carry_pct: dec!(6),
        buildup: None,
    }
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
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn app() -> Router {
    let e = d(2026, 12, 29);
    let old = d(2026, 11, 24);
    let day = d(2026, 12, 18);
    let snaps = vec![
        snapshot(ts(d(2026, 11, 20), 4, 0), old, dec!(1000)),
        snapshot(ts(day, 4, 0), e, dec!(1000)),
        snapshot(ts(day, 4, 1), e, dec!(1500)),
        snapshot(ts(day, 4, 2), e, dec!(3000)),
    ];
    let mut fut = Vec::new();
    for i in 0..8u32 {
        fut.push(fut_row(d(2026, 12, 1 + i), dec!(1), dec!(2)));
    }
    api_router_with(
        AppState::default()
            .with_intraday_chain_reader(Arc::new(FakeChain(snaps)))
            .with_futures_oi_reader(Arc::new(FakeFutures(fut))),
    )
}

#[tokio::test]
async fn oi_timeseries_projects_points_and_smart_zones() {
    let (status, body) = get(
        app(),
        "/api/v2/options/oi-timeseries?symbol=NIFTY&expiry=2026-12-29&as_of=2026-12-18",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(data["underlying"], json!("NIFTY"));
    assert_eq!(data["expiry"], json!("2026-12-29"));
    assert_eq!(
        data["available_expiries"],
        json!(["2026-11-24", "2026-12-29"])
    );
    assert_eq!(data["truncated"], json!(false));
    let pts = data["points"].as_array().unwrap();
    assert_eq!(pts.len(), 3);
    assert_eq!(pts[0]["ce_oi"], json!("3000"));
    assert_eq!(pts[0]["pe_oi"], json!("6000"));
    assert_eq!(pts[0]["pcr"], json!("2"));
    assert_eq!(pts[0]["pe_ce_oi_diff"], json!("3000"));
    assert_eq!(pts[0]["atm_strike"], json!("25000"));
    assert_eq!(pts[0]["straddle_premium"], json!("190"));
    assert_eq!(pts[2]["ce_oi"], json!("9000"));
    assert_eq!(data["smart_oi"]["spot"], json!("25010"));
    assert!(data["smart_oi"]["support_zones"].is_array());
}

#[tokio::test]
async fn oi_timeseries_replays_expired_expiry_and_caps_points() {
    let (status, body) = get(
        app(),
        "/api/v2/options/oi-timeseries?symbol=NIFTY&expiry=2026-11-24",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["points"].as_array().unwrap().len(), 1);

    let (status, body) = get(
        app(),
        "/api/v2/options/oi-timeseries?symbol=NIFTY&expiry=2026-12-29&limit=2",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["points"].as_array().unwrap().len(), 2);
    assert_eq!(body["data"]["truncated"], json!(true));
}

#[tokio::test]
async fn oi_timeseries_rejects_bad_queries_and_missing_data() {
    for uri in [
        "/api/v2/options/oi-timeseries",
        "/api/v2/options/oi-timeseries?symbol=NIFTY&bogus=1",
        "/api/v2/options/oi-timeseries?symbol=NIFTY&expiry=nope",
        "/api/v2/options/oi-timeseries?symbol=NIFTY&limit=0",
        "/api/v2/options/oi-timeseries?symbol=NIFTY&limit=99999",
    ] {
        let (status, body) = get(app(), uri).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{uri}: {body}");
        assert_eq!(body["error"]["code"], json!("validation_invalid_request"));
    }
    let (status, _) = get(
        app(),
        "/api/v2/options/oi-timeseries?symbol=NIFTY&expiry=2027-01-01",
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn derivatives_routes_never_fabricate_empty_series() {
    // `AppState::default()` has a live quote store whose ring buffer is empty, and no durable
    // futures reader: the intraday route answers 404 (no data), the futures route 503.
    let bare = || api_router_with(AppState::default());
    let (status, body) = get(bare(), "/api/v2/options/oi-timeseries?symbol=NIFTY").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = get(bare(), "/api/v2/futures/buildup-cycle?symbol=NIFTY").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["code"], json!("service_unavailable"));
}

#[tokio::test]
async fn futures_cycle_classifies_sessions_and_scans_regime() {
    let (status, body) = get(app(), "/api/v2/futures/buildup-cycle?symbol=NIFTY").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(data["sessions"].as_array().unwrap().len(), 8);
    assert_eq!(data["sessions"][0]["phase"], json!("long_buildup"));
    assert_eq!(data["cycle"]["lb_days"], json!(8));
    assert_eq!(data["cycle"]["sb_days"], json!(0));
    assert_eq!(data["cycle"]["regime"], json!("sustained_accumulation"));
    assert_eq!(data["cycle"]["avg_basis_pct"], json!("0.2"));
    assert_eq!(data["latest_annualized_carry_pct"], json!("6"));

    let (status, body) = get(
        app(),
        "/api/v2/futures/buildup-cycle?symbol=NIFTY&sessions=3",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["sessions"].as_array().unwrap().len(), 3);
    assert_eq!(
        body["data"]["cycle"]["regime"],
        json!("range_bound_option_sell")
    );
}

#[tokio::test]
async fn futures_cycle_validates_query() {
    for uri in [
        "/api/v2/futures/buildup-cycle",
        "/api/v2/futures/buildup-cycle?symbol=NIFTY&sessions=251",
        "/api/v2/futures/buildup-cycle?symbol=NIFTY&from=2026-12-05&to=2026-12-01",
        "/api/v2/futures/buildup-cycle?symbol=NIFTY&x=1",
    ] {
        let (status, _) = get(app(), uri).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{uri}");
    }
}

#[tokio::test]
async fn futures_heatmap_requires_reader_and_aggregates_entries() {
    let bare = || api_router_with(AppState::default());
    let (status, body) = get(bare(), "/api/v2/futures/heatmap").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");

    let (status, body) = get(app(), "/api/v2/futures/heatmap").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let entries = body["data"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["underlying"], json!("NIFTY"));
    assert_eq!(entries[0]["regime"], json!("long_buildup"));
    let sectors = body["data"]["sectors"].as_array().unwrap();
    assert_eq!(sectors.len(), 1);
    assert_eq!(sectors[0]["sector"], json!("Unclassified"));
    assert_eq!(sectors[0]["long_buildup"], json!(1));

    let (status, _) = get(app(), "/api/v2/futures/heatmap?limit=0").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

//! Integration tests for Step 33:
//! - Screener named universe resolution (`runtime 0038` item 1) and metric ranking + cursor
//!   pagination (`runtime 0038` item 2).
//! - `FeedMarketReader::options_oi_timeseries` and `futures_buildup_cycle` (`runtime 0046` item 1).
//! - `GET /api/v2/futures/heatmap` with sector aggregation and filtering (`runtime 0046` item 2).

use std::sync::Arc;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_agent_chat_tools::ports::error::PortErrorKind;
use tantra_agent_chat_tools::ports::market::MarketReader;
use tantra_core::PortError as FeedPortError;
use tantra_core::{Exchange, InstrumentId, OptionType};
use tantra_market_store::{
    FuturesContinuousOiReader, FuturesContinuousOiRow, IndexMembershipProjection,
    IndexMembershipProjectionReader, IntradayChainSnapshot, IntradayChainStrikeRow,
    IntradayChainTimeseriesReader,
};
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits, SharedRiskEngine};
use tantra_runtime_engine::chat::chat_market::FeedMarketReader;
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::{AppState, api_router_with};
use tower::util::ServiceExt;

type FeedResult<T> = Result<T, FeedPortError>;

const DAY: u64 = 86_400_000_000_000;
/// 2026-12-10T00:00:00Z.
const T0: u64 = 1_796_860_800_000_000_000;

fn d(y: i32, m: u32, day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, day).unwrap()
}

fn ts(day: NaiveDate, h: u32, m: u32) -> DateTime<Utc> {
    Utc.from_utc_datetime(&day.and_hms_opt(h, m, 0).unwrap())
}

fn daily(symbol: &str, close: f64) -> tantra_runtime_server::market_feed::ColumnarSlice {
    let spec = BarSpecification::new(1, BarAggregation::Day, PriceType::Last);
    let mut builder =
        ColumnarSliceBuilder::new(InstrumentId::try_new(Exchange::Nse, symbol).unwrap(), spec);
    builder
        .push(
            UnixNanos::from_u64(T0 + DAY),
            close,
            close + 1.0,
            close - 1.0,
            close,
            1000.0,
        )
        .unwrap();
    builder.finish().unwrap()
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

#[tokio::test]
async fn screener_named_universe_and_metric_ranking_pagination() {
    let tcs_id = InstrumentId::try_new(Exchange::Nse, "TCS").unwrap();
    let infy_id = InstrumentId::try_new(Exchange::Nse, "INFY").unwrap();
    let reliance_id = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();

    let dataset = Dataset::from_slices(vec![
        daily("TCS", 3500.0),
        daily("INFY", 1500.0),
        daily("RELIANCE", 2800.0),
    ])
    .unwrap();

    let universes = IndexMembershipProjectionReader::from_rows(vec![
        IndexMembershipProjection {
            index_id: "nifty50".into(),
            display_name: Some("NIFTY 50".into()),
            instrument: tcs_id,
            series: None,
            isin: None,
            sector: None,
            from_date: d(2020, 1, 1),
            to_date: None,
            weight: None,
            source: "test".into(),
        },
        IndexMembershipProjection {
            index_id: "nifty50".into(),
            display_name: Some("NIFTY 50".into()),
            instrument: infy_id,
            series: None,
            isin: None,
            sector: None,
            from_date: d(2020, 1, 1),
            to_date: None,
            weight: None,
            source: "test".into(),
        },
        IndexMembershipProjection {
            index_id: "nifty50".into(),
            display_name: Some("NIFTY 50".into()),
            instrument: reliance_id,
            series: None,
            isin: None,
            sector: None,
            from_date: d(2020, 1, 1),
            to_date: None,
            weight: None,
            source: "test".into(),
        },
    ]);

    let state =
        AppState::from_reader(DatasetReader::from_dataset(dataset)).with_universes(universes);

    // 1. Named universe with `index:` prefix + `sort_by=close` (defaults to desc) + `limit=2`
    let (status, body) = get(
        api_router_with(state.clone()),
        "/api/v2/screener/scans?universe=index:NIFTY50&sort_by=close&limit=2",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = body["data"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["instrument_id"]["symbol"], json!("TCS"));
    assert_eq!(rows[1]["instrument_id"]["symbol"], json!("RELIANCE"));
    assert_eq!(body["data"]["truncated"], json!(true));
    assert_eq!(body["data"]["next_cursor"], json!("RELIANCE.NSE"));

    // 2. Resume with cursor in sorted order -> returns INFY
    let (status, body2) = get(
        api_router_with(state.clone()),
        "/api/v2/screener/scans?universe=NIFTY50&sort_by=close&sort_dir=desc&limit=2&cursor=RELIANCE.NSE",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body2}");
    let rows2 = body2["data"]["rows"].as_array().unwrap();
    assert_eq!(rows2.len(), 1);
    assert_eq!(rows2[0]["instrument_id"]["symbol"], json!("INFY"));
    assert_eq!(body2["data"]["truncated"], json!(false));

    // 3. Ascending order
    let (status, body_asc) = get(
        api_router_with(state.clone()),
        "/api/v2/screener/scans?universe=NIFTY50&sort_by=close&sort_dir=asc",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body_asc}");
    let rows_asc = body_asc["data"]["rows"].as_array().unwrap();
    assert_eq!(rows_asc[0]["instrument_id"]["symbol"], json!("INFY"));
    assert_eq!(rows_asc[2]["instrument_id"]["symbol"], json!("TCS"));

    // 4. Unknown named universe -> 422 unknown_universe
    let (status, body_err) = get(
        api_router_with(state),
        "/api/v2/screener/scans?universe=DOES_NOT_EXIST",
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body_err}");
    assert_eq!(
        body_err["error"]["context"]["reason"],
        json!("unknown_universe")
    );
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
    ) -> FeedResult<Vec<IntradayChainSnapshot>> {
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

    async fn list_intraday_chain_expiries(&self, _: &str) -> FeedResult<Vec<NaiveDate>> {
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
        underlying: &str,
        from: Option<NaiveDate>,
        to: Option<NaiveDate>,
        limit: Option<usize>,
    ) -> FeedResult<Vec<FuturesContinuousOiRow>> {
        let mut rows: Vec<_> = self
            .0
            .iter()
            .filter(|r| {
                r.underlying == underlying
                    && from.is_none_or(|f| r.trade_date >= f)
                    && to.is_none_or(|t| r.trade_date <= t)
            })
            .cloned()
            .collect();
        if let Some(l) = limit {
            let skip = rows.len().saturating_sub(l);
            rows.drain(..skip);
        }
        Ok(rows)
    }

    async fn list_futures_underlyings(&self) -> FeedResult<Vec<String>> {
        let mut out: Vec<String> = self.0.iter().map(|r| r.underlying.clone()).collect();
        out.sort();
        out.dedup();
        Ok(out)
    }
}

#[tokio::test]
async fn feed_market_reader_wires_oi_timeseries_and_futures_buildup_cycle() {
    let dataset = Dataset::from_slices(vec![daily("NIFTY", 25000.0)]).unwrap();
    let reader = Arc::new(DatasetReader::from_dataset(dataset));
    let risk = SharedRiskEngine::new(RiskEngine::new(RiskLimits::default(), OtrConfig::default()));
    let bare = FeedMarketReader::new(reader.clone(), reader.clone(), reader, risk);

    let err_oi = bare
        .options_oi_timeseries("NIFTY", None, None, None)
        .await
        .unwrap_err();
    assert_eq!(err_oi.kind, PortErrorKind::Unavailable);

    let err_fut = bare.futures_buildup_cycle("NIFTY", None).await.unwrap_err();
    assert_eq!(err_fut.kind, PortErrorKind::Unavailable);

    let exp = d(2026, 12, 29);
    let day = d(2026, 12, 10);
    let snap = IntradayChainSnapshot {
        as_of: ts(day, 9, 20),
        underlying: "NIFTY".into(),
        expiry: exp,
        spot: Some(dec!(25010)),
        strikes: vec![
            IntradayChainStrikeRow {
                as_of: ts(day, 9, 20),
                underlying: "NIFTY".into(),
                expiry: exp,
                strike: dec!(25000),
                option_type: OptionType::Call,
                open_interest: dec!(1000),
                oi_change: dec!(100),
                implied_volatility: None,
                delta: None,
                gamma: None,
                theta: None,
                vega: None,
                ltp: Some(dec!(120)),
            },
            IntradayChainStrikeRow {
                as_of: ts(day, 9, 20),
                underlying: "NIFTY".into(),
                expiry: exp,
                strike: dec!(25000),
                option_type: OptionType::Put,
                open_interest: dec!(1500),
                oi_change: dec!(200),
                implied_volatility: None,
                delta: None,
                gamma: None,
                theta: None,
                vega: None,
                ltp: Some(dec!(110)),
            },
        ],
    };
    let fut_row = FuturesContinuousOiRow {
        underlying: "NIFTY".into(),
        exchange: "NFO".into(),
        trade_date: day,
        near_expiry: exp,
        next_expiry: None,
        spot_close: dec!(25000),
        fut_close: dec!(25050),
        price_chg_pct: dec!(1.2),
        oi_contracts: dec!(500000),
        chg_in_oi: dec!(15000),
        oi_chg_pct: dec!(3.1),
        basis_pct: dec!(0.2),
        annualized_carry_pct: dec!(6.0),
        buildup: None,
    };

    let wired = bare
        .with_intraday_chain_reader(Arc::new(FakeChain(vec![snap])))
        .with_futures_oi_reader(Arc::new(FakeFutures(vec![fut_row])));

    let oi = wired
        .options_oi_timeseries("NIFTY", Some(exp), Some(day), Some(10))
        .await
        .unwrap();
    assert_eq!(oi.underlying, "NIFTY");
    assert_eq!(oi.points.len(), 1);
    assert_eq!(oi.points[0].ce_oi, dec!(1000));
    assert_eq!(oi.points[0].pe_oi, dec!(1500));
    assert_eq!(oi.points[0].atm_straddle, Some(dec!(230)));

    let cycle = wired
        .futures_buildup_cycle("NIFTY", Some(10))
        .await
        .unwrap();
    assert_eq!(cycle.underlying, "NIFTY");
    assert_eq!(cycle.sessions.len(), 1);
    assert_eq!(cycle.sessions[0].regime, "long_buildup");
}

#[tokio::test]
async fn futures_heatmap_multi_underlying_and_limit() {
    let day = d(2026, 12, 10);
    let exp = d(2026, 12, 29);
    let row = |u: &str, price: Decimal, oi: Decimal| FuturesContinuousOiRow {
        underlying: u.into(),
        exchange: "NFO".into(),
        trade_date: day,
        near_expiry: exp,
        next_expiry: None,
        spot_close: dec!(1000),
        fut_close: dec!(1005),
        price_chg_pct: price,
        oi_contracts: dec!(100000),
        chg_in_oi: dec!(5000),
        oi_chg_pct: oi,
        basis_pct: dec!(0.5),
        annualized_carry_pct: dec!(7.0),
        buildup: None,
    };
    let state = AppState::default().with_futures_oi_reader(Arc::new(FakeFutures(vec![
        row("INFY", dec!(1.0), dec!(2.0)),
        row("RELIANCE", dec!(-1.0), dec!(2.0)),
        row("TCS", dec!(1.0), dec!(-2.0)),
    ])));

    let (status, body) = get(api_router_with(state.clone()), "/api/v2/futures/heatmap").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let entries = body["data"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0]["underlying"], json!("INFY"));
    assert_eq!(entries[0]["regime"], json!("long_buildup"));
    assert_eq!(entries[1]["underlying"], json!("RELIANCE"));
    assert_eq!(entries[1]["regime"], json!("short_buildup"));
    assert_eq!(entries[2]["underlying"], json!("TCS"));
    assert_eq!(entries[2]["regime"], json!("short_covering"));

    let (status, limited) = get(api_router_with(state), "/api/v2/futures/heatmap?limit=2").await;
    assert_eq!(status, StatusCode::OK, "{limited}");
    assert_eq!(limited["data"]["entries"].as_array().unwrap().len(), 2);
}

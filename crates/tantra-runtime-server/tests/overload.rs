//! Gap 0019: bounded compute, request deadlines, load shedding and per-caller rate limits.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use tantra_runtime_api::ErrorCode;
use tantra_runtime_server::limits::{ComputePool, LimitsState, RequestLimits, request_limits};
use tower::util::ServiceExt;

fn limits() -> RequestLimits {
    RequestLimits {
        max_in_flight: 64,
        default_timeout: Duration::from_millis(100),
        study_timeout: Duration::from_millis(100),
        burst: 1000,
        refill_per_sec: 1000,
        compute_slots: 2,
        ..RequestLimits::default()
    }
}

async fn slow() -> Response {
    tokio::time::sleep(Duration::from_millis(400)).await;
    StatusCode::OK.into_response()
}

async fn heavy(State(pool): State<ComputePool>) -> Response {
    match pool
        .run(|| std::thread::sleep(Duration::from_millis(300)))
        .await
    {
        Ok(()) => StatusCode::OK.into_response(),
        Err(d) => {
            assert_eq!(d.code, ErrorCode::RateLimited);
            StatusCode::TOO_MANY_REQUESTS.into_response()
        }
    }
}

fn app(l: RequestLimits, pool: ComputePool) -> Router {
    Router::new()
        .route("/slow", get(slow))
        .route("/heavy", get(heavy))
        .route("/health", get(|| async { StatusCode::OK }))
        .with_state(pool)
        .layer(axum::middleware::from_fn_with_state(
            LimitsState::new(l),
            request_limits,
        ))
}

async fn status(router: &Router, uri: &str) -> StatusCode {
    router
        .clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn a_slow_handler_hits_the_deadline() {
    let router = app(limits(), ComputePool::new(2));
    assert_eq!(status(&router, "/slow").await, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(status(&router, "/health").await, StatusCode::OK);
}

#[tokio::test]
async fn excess_concurrency_is_shed_with_503() {
    let l = RequestLimits {
        max_in_flight: 1,
        default_timeout: Duration::from_secs(5),
        ..limits()
    };
    let router = app(l, ComputePool::new(2));
    let (a, b) = tokio::join!(status(&router, "/slow"), status(&router, "/slow"));
    let mut got = [a, b];
    got.sort();
    assert_eq!(got, [StatusCode::OK, StatusCode::SERVICE_UNAVAILABLE]);
}

#[tokio::test]
async fn an_empty_token_bucket_answers_429() {
    let l = RequestLimits {
        burst: 2,
        refill_per_sec: 0,
        ..limits()
    };
    let router = app(l, ComputePool::new(2));
    assert_eq!(status(&router, "/health").await, StatusCode::OK);
    assert_eq!(status(&router, "/health").await, StatusCode::OK);
    assert_eq!(
        status(&router, "/health").await,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_compute_returns_429_and_health_stays_fast() {
    let l = RequestLimits {
        default_timeout: Duration::from_secs(5),
        ..limits()
    };
    let router = Arc::new(app(l, ComputePool::new(2)));
    let heavy: Vec<_> = (0..6)
        .map(|_| {
            let r = Arc::clone(&router);
            tokio::spawn(async move { status(&r, "/heavy").await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let t = Instant::now();
    assert_eq!(status(&router, "/health").await, StatusCode::OK);
    assert!(
        t.elapsed() < Duration::from_millis(200),
        "{:?}",
        t.elapsed()
    );
    let mut ok = 0;
    let mut limited = 0;
    for h in heavy {
        match h.await.unwrap() {
            StatusCode::OK => ok += 1,
            StatusCode::TOO_MANY_REQUESTS => limited += 1,
            other => panic!("unexpected {other}"),
        }
    }
    assert_eq!(ok, 2);
    assert_eq!(limited, 4);
}

// ---- real study endpoints under a saturated compute pool (runtime gap 0019, step 16) ----

fn study_daily_slice(
    symbol: &str,
    days: usize,
) -> tantra_runtime_server::market_feed::ColumnarSlice {
    use chrono::{Datelike as _, NaiveDate};
    use tantra_core::{Exchange, InstrumentId};
    use tantra_runtime_server::market_feed::ColumnarSliceBuilder;
    use tantra_runtime_server::market_feed::wire::{
        BarAggregation, BarSpecification, PriceType, UnixNanos,
    };
    let spec = BarSpecification::new(1, BarAggregation::Day, PriceType::Last);
    let mut builder =
        ColumnarSliceBuilder::new(InstrumentId::try_new(Exchange::Nse, symbol).unwrap(), spec);
    let mut cur = NaiveDate::from_ymd_opt(2025, 6, 16).unwrap();
    let mut price = 2400.0_f64;
    let mut count = 0usize;
    while count < days {
        if !matches!(cur.weekday(), chrono::Weekday::Sat | chrono::Weekday::Sun) {
            let step = [14.0, -9.0, 21.0, -26.0, 8.0][count % 5];
            let close = price + step;
            let ts = UnixNanos::from_datetime(cur.and_hms_opt(10, 0, 0).unwrap().and_utc());
            builder
                .push(
                    ts,
                    price,
                    price.max(close) + 5.0,
                    price.min(close) - 5.0,
                    close,
                    100_000.0,
                )
                .unwrap();
            price = close;
            count += 1;
        }
        cur = cur.succ_opt().unwrap();
    }
    builder.finish().unwrap()
}

/// Builds the study app with one compute slot and holds that slot busy for a while.
async fn saturated_study_app() -> Router {
    use tantra_runtime_server::market_feed::ports::{DepthReader, InstrumentMaster, QuoteReader};
    use tantra_runtime_server::market_feed::{Dataset, DatasetReader};
    use tantra_runtime_server::{AppState, api_router_with};
    let dataset = Dataset::from_slices(vec![
        study_daily_slice("RELIANCE", 95),
        study_daily_slice("TANLA", 95),
    ])
    .unwrap();
    let reader = Arc::new(DatasetReader::from_dataset(dataset));
    let state = AppState::new(
        Arc::clone(&reader) as Arc<dyn InstrumentMaster>,
        Arc::clone(&reader) as Arc<dyn tantra_runtime_server::market_feed::ports::BarReader>,
        Arc::clone(&reader) as Arc<dyn QuoteReader>,
        reader as Arc<dyn DepthReader>,
    )
    .with_compute_slots(1);
    let pool = state.compute.clone();
    tokio::spawn(async move {
        let _ = pool
            .run(|| std::thread::sleep(Duration::from_millis(1500)))
            .await;
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    api_router_with(state)
}

async fn post_study(
    router: &Router,
    uri: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let res = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or_default())
}

fn assert_saturated(status: StatusCode, body: &serde_json::Value) {
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["code"], "rate_limited", "{body}");
    assert_eq!(
        body["error"]["context"]["reason"], "compute_saturated",
        "{body}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returns_study_sheds_with_429_when_compute_is_saturated() {
    let app = saturated_study_app().await;
    let (s, b) = post_study(
        &app,
        "/api/v2/studies/experimental-analysis/returns",
        serde_json::json!({
            "instrument_id": "NSE:RELIANCE",
            "asset_class": "fno_stock",
            "period": "weekly_expiry",
            "sub_cycle": "current",
            "calc_type": "open_to_close",
            "start_date": "2025-06-16",
            "end_date": "2025-11-15"
        }),
    )
    .await;
    assert_saturated(s, &b);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn correlation_study_sheds_with_429_when_compute_is_saturated() {
    let app = saturated_study_app().await;
    let (s, b) = post_study(
        &app,
        "/api/v2/studies/experimental-analysis/correlation",
        serde_json::json!({
            "primary_id": "NSE:RELIANCE",
            "benchmark_id": "NSE:TANLA",
            "symbols": ["NSE:RELIANCE", "NSE:TANLA"],
            "start_date": "2025-06-16",
            "end_date": "2025-11-15",
            "rolling_window": 15
        }),
    )
    .await;
    assert_saturated(s, &b);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recommend_hedge_sheds_with_429_when_compute_is_saturated() {
    let app = saturated_study_app().await;
    let (s, b) = post_study(
        &app,
        "/api/v2/studies/strategy-loop/recommend-hedge",
        serde_json::json!({
            "instrument_id": "NSE:RELIANCE",
            "asset_class": "fno_stock",
            "timeframe": "1d",
            "start_date": "2025-06-16",
            "end_date": "2025-11-15",
            "expiry_horizon": "weekly"
        }),
    )
    .await;
    assert_saturated(s, &b);
}

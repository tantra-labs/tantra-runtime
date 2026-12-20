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
use tantra_runtime_api_rest::limits::{ComputePool, LimitsState, RequestLimits, request_limits};
use tower::util::ServiceExt;

fn limits() -> RequestLimits {
    RequestLimits {
        max_in_flight: 64,
        default_timeout: Duration::from_millis(100),
        study_timeout: Duration::from_millis(100),
        burst: 1000,
        refill_per_sec: 1000,
        compute_slots: 2,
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

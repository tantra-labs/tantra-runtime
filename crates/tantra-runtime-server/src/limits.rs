//! Bounded compute and request limits (gap 0019).
//!
//! * [`ComputePool`]: a semaphore around CPU-heavy study handlers. A saturated pool answers
//!   429 `rate_limited` instead of queueing, and the work runs under `block_in_place` so it
//!   cannot starve the other tasks of its worker.
//! * [`RequestLimits`] + [`request_limits`]: one middleware that enforces a global concurrency
//!   cap (excess is shed with 503), a per-route-class deadline (504 `timeout`) and a per-caller
//!   token bucket (429). Integer arithmetic only.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use serde_json::json;
use tantra_runtime_api::{ErrorCode, ErrorDetail};
use tokio::sync::{Mutex, Semaphore};

use crate::auth::TokenInfo;
use crate::market::error;
use tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID;

/// Limits applied by [`request_limits`] and [`ComputePool`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestLimits {
    /// Requests in flight at once; excess requests are shed with 503.
    pub max_in_flight: usize,
    /// Deadline for ordinary routes.
    pub default_timeout: Duration,
    /// Deadline for study / sweep / MCP routes.
    pub study_timeout: Duration,
    /// Token-bucket capacity per caller (requests).
    pub burst: u32,
    /// Token-bucket refill per caller (requests per second).
    pub refill_per_sec: u32,
    /// CPU-heavy handlers running at once.
    pub compute_slots: usize,
    /// After shutdown begins, how long the server keeps serving with `/readyz` at 503 before
    /// it stops accepting (lets a load balancer drop it).
    pub drain_grace: Duration,
    /// How long in-flight requests get to finish once accepting stops.
    pub drain_timeout: Duration,
}

impl Default for RequestLimits {
    fn default() -> Self {
        Self {
            max_in_flight: 512,
            default_timeout: Duration::from_secs(10),
            study_timeout: Duration::from_secs(120),
            burst: 200,
            refill_per_sec: 100,
            compute_slots: std::thread::available_parallelism().map_or(2, usize::from),
            drain_grace: Duration::ZERO,
            drain_timeout: Duration::from_secs(30),
        }
    }
}

/// Bounded admission for CPU-heavy work.
#[derive(Clone, Debug)]
pub struct ComputePool {
    slots: Arc<Semaphore>,
}

impl Default for ComputePool {
    fn default() -> Self {
        Self::new(RequestLimits::default().compute_slots)
    }
}

impl ComputePool {
    /// A pool admitting `slots` concurrent computations (at least one).
    pub fn new(slots: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(slots.max(1))),
        }
    }

    /// Runs `work` if a slot is free, else answers 429 `rate_limited` / `compute_saturated`.
    ///
    /// On a multi-thread runtime the work runs under `block_in_place` so its worker is
    /// replaced while it computes; a current-thread runtime (tests) runs it inline.
    pub async fn run<R>(&self, work: impl FnOnce() -> R) -> Result<R, ErrorDetail> {
        let permit = Arc::clone(&self.slots).try_acquire_owned().map_err(|_| {
            ErrorDetail::new(ErrorCode::RateLimited, "compute capacity is saturated")
                .with_context(json!({"reason": "compute_saturated"}))
        })?;
        let multi = tokio::runtime::Handle::current().runtime_flavor()
            == tokio::runtime::RuntimeFlavor::MultiThread;
        let out = if multi {
            tokio::task::block_in_place(work)
        } else {
            work()
        };
        drop(permit);
        Ok(out)
    }
}

struct Bucket {
    millitokens: u64,
    last: Instant,
}

/// State of the [`request_limits`] middleware.
#[derive(Clone)]
pub struct LimitsState {
    limits: RequestLimits,
    in_flight: Arc<Semaphore>,
    buckets: Arc<Mutex<HashMap<String, Bucket>>>,
}

impl LimitsState {
    /// Middleware state for `limits`.
    pub fn new(limits: RequestLimits) -> Self {
        Self {
            limits,
            in_flight: Arc::new(Semaphore::new(limits.max_in_flight.max(1))),
            buckets: Arc::default(),
        }
    }

    /// Takes one token from `caller`'s bucket; false when it is empty.
    async fn take(&self, caller: &str, now: Instant) -> bool {
        let cap = u64::from(self.limits.burst.max(1)) * 1000;
        let mut map = self.buckets.lock().await;
        let b = map.entry(caller.to_owned()).or_insert(Bucket {
            millitokens: cap,
            last: now,
        });
        let elapsed_ms =
            u64::try_from(now.saturating_duration_since(b.last).as_millis()).unwrap_or(u64::MAX);
        b.millitokens = b
            .millitokens
            .saturating_add(elapsed_ms.saturating_mul(u64::from(self.limits.refill_per_sec)))
            .min(cap);
        b.last = now;
        if b.millitokens >= 1000 {
            b.millitokens -= 1000;
            true
        } else {
            false
        }
    }

    fn timeout_for(&self, method: &str, path: &str) -> Duration {
        let study = path.contains("/studies/")
            || path.ends_with("/mcp")
            || (method == "POST" && (path.ends_with("/sweeps") || path.ends_with("/backtests")));
        if study {
            self.limits.study_timeout
        } else {
            self.limits.default_timeout
        }
    }
}

/// Global concurrency cap, per-caller token bucket and per-class deadline.
pub async fn request_limits(
    State(limits): State<LimitsState>,
    request: Request,
    next: Next,
) -> Response {
    let caller = request
        .extensions()
        .get::<TokenInfo>()
        .map_or_else(|| DEFAULT_USER_ID.to_owned(), |t| t.token_id.clone());
    if !limits.take(&caller, Instant::now()).await {
        return error(
            ErrorDetail::new(ErrorCode::RateLimited, "request rate limit exceeded")
                .with_context(json!({"reason": "caller_rate_limit"})),
        );
    }
    let Ok(_permit) = Arc::clone(&limits.in_flight).try_acquire_owned() else {
        return error(
            ErrorDetail::new(ErrorCode::ServiceUnavailable, "server is overloaded")
                .with_context(json!({"reason": "load_shed"})),
        );
    };
    let deadline = limits.timeout_for(request.method().as_str(), request.uri().path());
    match tokio::time::timeout(deadline, next.run(request)).await {
        Ok(response) => response,
        Err(_) => error(
            ErrorDetail::new(ErrorCode::Timeout, "request exceeded its deadline")
                .with_context(json!({"reason": "request_timeout"})),
        ),
    }
}

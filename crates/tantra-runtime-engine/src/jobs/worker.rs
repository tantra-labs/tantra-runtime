//! Multi-process job worker driver backed by [`JobRegistry`] (runtime gap 0032).
//!
//! Multiple worker processes (or replicas) can run [`JobWorker`] concurrently
//! against one shared `SqlxJobRegistry`; atomic claim + monotonic fencing tokens
//! ensure each due job executes on at most one worker at a time.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::{Instant, MissedTickBehavior};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::jobs::fencing::FencingLease;
use crate::jobs::registry::{JobRegistry, JobStatus, RegistryError};

/// Outcome of attempting to claim and execute one job on a [`JobWorker`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerOutcome<T> {
    /// This worker won the atomic claim and executed the job under `lease`.
    Executed {
        /// Lease under which the job ran (contains the monotonic fencing token).
        lease: FencingLease,
        /// Value produced by the job handler.
        value: T,
    },
    /// Another worker already held a live lease (or the job was paused / pending approval).
    AlreadyClaimed,
}

/// Stateless worker coordinator driving atomic claim -> execute -> release over
/// any [`JobRegistry`] backend.
#[derive(Clone)]
pub struct JobWorker {
    registry: Arc<dyn JobRegistry>,
    worker_id: String,
    lease_ttl: Duration,
}

impl JobWorker {
    /// Creates a new worker bound to `registry` with identity `worker_id` and `lease_ttl`.
    pub fn new(
        registry: Arc<dyn JobRegistry>,
        worker_id: impl Into<String>,
        lease_ttl: Duration,
    ) -> Self {
        Self {
            registry,
            worker_id: worker_id.into(),
            lease_ttl: lease_ttl.max(Duration::from_secs(1)),
        }
    }

    /// Worker identifier stamped onto claimed leases.
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    /// Sweeps expired leases in the shared registry.
    pub async fn sweep_expired(&self, now: DateTime<Utc>) -> Result<Vec<Uuid>, RegistryError> {
        self.registry.sweep_expired_leases(now).await
    }

    /// Attempts to claim `job_id` atomically and run `op(lease)`.
    ///
    /// - If another worker holds an unexpired lease (or the job is paused /
    ///   pending approval), returns `Ok(WorkerOutcome::AlreadyClaimed)`.
    /// - While `op` runs the lease is renewed every `lease_ttl / 3`. If a renewal
    ///   fails with a fencing/not-found error (or transient errors persist past the
    ///   lease deadline) the op future is dropped (cancelled) and
    ///   `Err(RegistryError::LeaseLost)` is returned; nothing is released because
    ///   the fence is already lost.
    /// - On `Ok(value)` from `op`, releases the lease with `JobStatus::Active`
    ///   (or `Completed` for `once` jobs). The lease is released even when the
    ///   `once` lookup fails (the lookup error is then returned).
    /// - On `Err(err)` from `op`, the failure is recorded via
    ///   [`JobRegistry::release_lease_failed`]: the job stays `Active` (with
    ///   `last_error`/`consecutive_failures`) until `max_consecutive_failures`.
    ///
    /// Timestamps after the claim are `now + elapsed` (monotonic), keeping the
    /// caller's clock authoritative.
    pub async fn run_claimed<F, Fut, T, E>(
        &self,
        job_id: &Uuid,
        now: DateTime<Utc>,
        op: F,
    ) -> Result<Result<WorkerOutcome<T>, E>, RegistryError>
    where
        F: FnOnce(FencingLease) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: std::fmt::Display,
    {
        let lease = match self
            .registry
            .claim_job(job_id, &self.worker_id, self.lease_ttl, now)
            .await
        {
            Ok(lease) => lease,
            Err(RegistryError::InvalidState(_)) => return Ok(Ok(WorkerOutcome::AlreadyClaimed)),
            Err(e) => return Err(e),
        };

        let started = Instant::now();
        let at = |elapsed: Duration| now + chrono::Duration::from_std(elapsed).unwrap_or_default();
        let result = self
            .run_with_heartbeat(job_id, &lease, started, now, op)
            .await?;

        let done = at(started.elapsed());
        match result {
            Ok(value) => {
                let job = self.registry.get_job(job_id).await;
                let next_status = match &job {
                    Ok(Some(j)) if j.once => JobStatus::Completed,
                    _ => JobStatus::Active,
                };
                let released = self
                    .registry
                    .release_lease(
                        job_id,
                        &self.worker_id,
                        lease.fencing_token,
                        next_status,
                        done,
                    )
                    .await;
                match (job, released) {
                    (Ok(_), Ok(())) => Ok(Ok(WorkerOutcome::Executed { lease, value })),
                    (Ok(_), Err(e)) => Err(e),
                    (Err(e), Ok(())) => Err(e),
                    (Err(lookup), Err(release)) => Err(RegistryError::Backend(format!(
                        "job lookup failed ({lookup}) and lease release failed ({release})"
                    ))),
                }
            }
            Err(err) => {
                self.registry
                    .release_lease_failed(
                        job_id,
                        &self.worker_id,
                        lease.fencing_token,
                        &err.to_string(),
                        done,
                    )
                    .await?;
                Ok(Err(err))
            }
        }
    }

    /// Drives `op` while renewing the lease; returns the op result or `LeaseLost`.
    async fn run_with_heartbeat<F, Fut, T, E>(
        &self,
        job_id: &Uuid,
        lease: &FencingLease,
        started: Instant,
        now: DateTime<Utc>,
        op: F,
    ) -> Result<Result<T, E>, RegistryError>
    where
        F: FnOnce(FencingLease) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let period = (Duration::from_secs(lease.ttl_secs) / 3).max(Duration::from_millis(1));
        let mut ticker = tokio::time::interval_at(started + period, period);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut deadline = started + Duration::from_secs(lease.ttl_secs);

        let op_fut = op(lease.clone());
        tokio::pin!(op_fut);
        loop {
            tokio::select! {
                result = &mut op_fut => return Ok(result),
                _ = ticker.tick() => {
                    let hb_at = now + chrono::Duration::from_std(started.elapsed()).unwrap_or_default();
                    match self
                        .registry
                        .heartbeat_lease(job_id, &self.worker_id, lease.fencing_token, hb_at)
                        .await
                    {
                        Ok(()) => deadline = Instant::now() + Duration::from_secs(lease.ttl_secs),
                        Err(e @ (RegistryError::Lease(_) | RegistryError::JobNotFound(_))) => {
                            return Err(RegistryError::LeaseLost {
                                job_id: *job_id,
                                reason: e.to_string(),
                            });
                        }
                        Err(e) if Instant::now() >= deadline => {
                            return Err(RegistryError::LeaseLost {
                                job_id: *job_id,
                                reason: format!("renewal failing past lease deadline: {e}"),
                            });
                        }
                        // Transient backend error before the deadline: retry next tick.
                        Err(_) => {}
                    }
                }
            }
        }
    }
}

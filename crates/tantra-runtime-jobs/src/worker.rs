//! Multi-process job worker driver backed by [`JobRegistry`] (runtime gap 0032).
//!
//! Multiple worker processes (or replicas) can run [`JobWorker`] concurrently
//! against one shared `SqlxJobRegistry`; atomic claim + monotonic fencing tokens
//! ensure each due job executes on at most one worker at a time.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::fencing::FencingLease;
use crate::registry::{JobRegistry, JobStatus, RegistryError};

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
    /// - On `Ok(value)` from `op`, releases the lease with `JobStatus::Active`
    ///   (or `Completed` for `once` jobs, honoured by the registry).
    /// - On `Err(err)` from `op`, releases the lease with `JobStatus::Failed`
    ///   before propagating `err`.
    pub async fn run_claimed<F, Fut, T, E>(
        &self,
        job_id: &Uuid,
        now: DateTime<Utc>,
        op: F,
    ) -> Result<Result<WorkerOutcome<T>, E>, RegistryError>
    where
        F: FnOnce(FencingLease) -> Fut,
        Fut: Future<Output = Result<T, E>>,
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

        let result = op(lease.clone()).await;
        match result {
            Ok(value) => {
                let next_status = self
                    .registry
                    .get_job(job_id)
                    .await?
                    .map(|j| {
                        if j.once {
                            JobStatus::Completed
                        } else {
                            JobStatus::Active
                        }
                    })
                    .unwrap_or(JobStatus::Active);
                self.registry
                    .release_lease(
                        job_id,
                        &self.worker_id,
                        lease.fencing_token,
                        next_status,
                        now,
                    )
                    .await?;
                Ok(Ok(WorkerOutcome::Executed { lease, value }))
            }
            Err(err) => {
                let _ = self
                    .registry
                    .release_lease(
                        job_id,
                        &self.worker_id,
                        lease.fencing_token,
                        JobStatus::Failed,
                        now,
                    )
                    .await;
                Ok(Err(err))
            }
        }
    }
}

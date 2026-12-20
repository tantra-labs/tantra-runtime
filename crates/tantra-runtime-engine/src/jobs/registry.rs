//! Persistent Job Registry and State Machine (Honba ADR 0017 / Jesse pattern).
//!
//! Manages job specifications, execution states, budget usage, and lease fencing.
//! Safely persists to `~/.tantra/jobs.json` or custom path via atomic tmp-rename writes.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::jobs::budget::{BudgetExceededError, BudgetUsage, JobBudgets};
use crate::jobs::fencing::{FencingError, FencingLease};
use crate::jobs::scheduler::CronSchedule;

fn default_true() -> bool {
    true
}

/// Default number of consecutive failed runs after which a job is marked `Failed`.
pub const DEFAULT_MAX_CONSECUTIVE_FAILURES: u32 = 3;

fn default_max_consecutive_failures() -> u32 {
    DEFAULT_MAX_CONSECUTIVE_FAILURES
}

/// `last_error` recorded when a lease expires without release.
pub const EXPIRED_LEASE_ERROR: &str = "lease expired before release (worker crashed or stalled)";

/// Maximum number of characters retained in [`JobSpec::last_error`].
const LAST_ERROR_MAX_CHARS: usize = 512;

/// Operational status of a scheduled job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
pub enum JobStatus {
    /// Active and eligible for scheduled or manual execution.
    #[default]
    Active,
    /// Temporarily paused by operator or policy.
    Paused,
    /// Blocked awaiting human approval (e.g. manual threshold policy or budget breach).
    PendingApproval,
    /// Successfully ran to completion (e.g. for `once = true` jobs).
    Completed,
    /// Terminal failure or unrecoverable error.
    Failed,
}

impl std::fmt::Display for JobStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Active => write!(f, "Active"),
            Self::Paused => write!(f, "Paused"),
            Self::PendingApproval => write!(f, "PendingApproval"),
            Self::Completed => write!(f, "Completed"),
            Self::Failed => write!(f, "Failed"),
        }
    }
}

/// Policy for handling missed scheduled ticks (e.g. during daemon downtime).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum MissedPolicy {
    /// Skip missed ticks and advance to the next future schedule.
    #[default]
    Skip,
    /// Immediately catch up missed executions sequentially.
    CatchUp,
}

/// Approval policy for job executions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ApprovalPolicy {
    /// Automatically approve executions within budget.
    #[default]
    Auto,
    /// Always hold executions in `PendingApproval` until explicit human signoff.
    Manual,
}

/// Specification and runtime state of a background job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobSpec {
    /// Unique job ID.
    pub id: Uuid,
    /// Human-readable job name.
    pub name: String,
    /// High-level goal or strategy intent.
    #[serde(default)]
    pub goal: String,
    /// Cron schedule for the job.
    pub schedule: CronSchedule,
    /// Optional job description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional metadata key-value pairs.
    #[serde(default)]
    pub metadata: HashMap<String, String>,
    /// Whether the job is enabled.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Current job status.
    #[serde(default)]
    pub status: JobStatus,
    /// Multi-dimensional budget constraints.
    #[serde(default)]
    pub budgets: JobBudgets,
    /// Resource usage tracker.
    #[serde(default)]
    pub usage: BudgetUsage,
    /// Policy for missed scheduled ticks.
    #[serde(default)]
    pub missed_policy: MissedPolicy,
    /// Approval policy for executions.
    #[serde(default)]
    pub approval_policy: ApprovalPolicy,
    /// Currently active worker fencing lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_lease: Option<FencingLease>,
    /// Monotonic fencing counter.
    #[serde(default)]
    pub fencing_counter: u64,
    /// Creation timestamp.
    #[serde(default = "Utc::now")]
    pub created_at: DateTime<Utc>,
    /// Last execution timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<DateTime<Utc>>,
    /// Next scheduled execution timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at: Option<DateTime<Utc>>,
    /// Whether execution is strictly read-only.
    #[serde(default)]
    pub read_only: bool,
    /// Whether to run only once then mark completed.
    #[serde(default)]
    pub once: bool,
    /// Failed runs (op error or expired lease) since the last success.
    #[serde(default)]
    pub consecutive_failures: u32,
    /// Consecutive failures after which the job becomes `Failed` (min 1).
    #[serde(default = "default_max_consecutive_failures")]
    pub max_consecutive_failures: u32,
    /// Message of the most recent failed run (truncated).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

impl JobSpec {
    /// Creates a new job specification.
    pub fn new(name: impl Into<String>, schedule: CronSchedule) -> Self {
        let name_str = name.into();
        Self {
            id: Uuid::new_v4(),
            name: name_str.clone(),
            goal: name_str,
            schedule,
            description: None,
            metadata: HashMap::new(),
            enabled: true,
            status: JobStatus::Active,
            budgets: JobBudgets::default(),
            usage: BudgetUsage::default(),
            missed_policy: MissedPolicy::Skip,
            approval_policy: ApprovalPolicy::Auto,
            active_lease: None,
            fencing_counter: 0,
            created_at: Utc::now(),
            last_run_at: None,
            next_run_at: None,
            read_only: false,
            once: false,
            consecutive_failures: 0,
            max_consecutive_failures: DEFAULT_MAX_CONSECUTIVE_FAILURES,
            last_error: None,
        }
    }

    /// Sets how many consecutive failures turn the job `Failed` (clamped to at least 1).
    pub fn with_max_consecutive_failures(mut self, max: u32) -> Self {
        self.max_consecutive_failures = max.max(1);
        self
    }

    /// Records a failed run: counts the attempt, stores `error`, and marks an
    /// `Active` job `Failed` only once `max_consecutive_failures` is reached;
    /// otherwise it stays `Active` (transient failure policy).
    pub fn record_failure(&mut self, error: &str) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.last_error = Some(error.chars().take(LAST_ERROR_MAX_CHARS).collect());
        if self.status == JobStatus::Active
            && self.consecutive_failures >= self.max_consecutive_failures.max(1)
        {
            self.status = JobStatus::Failed;
        }
    }

    /// Records a successful run, clearing the failure streak.
    pub fn record_success(&mut self) {
        self.consecutive_failures = 0;
        self.last_error = None;
    }

    /// Sets the high-level goal.
    pub fn with_goal(mut self, goal: impl Into<String>) -> Self {
        self.goal = goal.into();
        self
    }

    /// Sets the job description.
    pub fn with_description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Adds metadata key-value pair.
    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    /// Sets the multi-dimensional budget constraints.
    pub fn with_budgets(mut self, budgets: JobBudgets) -> Self {
        self.budgets = budgets;
        self
    }

    /// Sets the policy for missed executions.
    pub fn with_missed_policy(mut self, policy: MissedPolicy) -> Self {
        self.missed_policy = policy;
        self
    }

    /// Sets the approval policy.
    pub fn with_approval_policy(mut self, policy: ApprovalPolicy) -> Self {
        self.approval_policy = policy;
        self
    }

    /// Sets whether execution is read-only.
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Sets whether the job runs only once.
    pub fn with_once(mut self, once: bool) -> Self {
        self.once = once;
        self
    }

    /// Disables the job (sets `enabled = false` and `status = Paused`).
    pub fn disable(mut self) -> Self {
        self.enabled = false;
        self.status = JobStatus::Paused;
        self
    }

    /// Enables the job (sets `enabled = true` and `status = Active`).
    pub fn enable(mut self) -> Self {
        self.enabled = true;
        self.status = JobStatus::Active;
        self
    }
}

/// Metadata key classifying a job (e.g. `trade-intent`); capped by [`PendingCap`].
pub const META_KIND: &str = "kind";
/// Metadata key naming the originating chat session; capped per session by [`PendingCap`].
pub const META_SESSION_ID: &str = "session_id";

/// Which cap a rejected [`JobRegistry::add_job_capped`] call hit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapScope {
    /// Total pending jobs of the kind.
    Total,
    /// Pending jobs of the kind for the job's session.
    Session,
}

/// Caps on `PendingApproval` jobs of one `kind`, enforced atomically at insert.
#[derive(Debug, Clone)]
pub struct PendingCap {
    /// Value of the `kind` metadata entry the cap applies to.
    pub kind: String,
    /// Maximum pending jobs of this kind across all sessions.
    pub max_total: usize,
    /// Maximum pending jobs of this kind per `session_id` metadata value.
    pub max_per_session: usize,
}

/// Errors returned by the persistent job registry.
#[derive(Debug, Error)]
pub enum RegistryError {
    #[error("Job with ID {0} not found")]
    JobNotFound(Uuid),

    #[error("Job with name '{0}' already exists")]
    JobAlreadyExists(String),

    #[error("Lease error: {0}")]
    Lease(#[from] FencingError),

    #[error("Budget exceeded: {0}")]
    Budget(#[from] BudgetExceededError),

    #[error("Invalid job state transition: {0}")]
    InvalidState(String),

    /// An insert was refused because a pending-job cap was already reached.
    #[error("pending job cap exceeded ({scope:?}, limit {limit})")]
    CapExceeded {
        /// Which cap was hit.
        scope: CapScope,
        /// The configured limit.
        limit: usize,
    },

    /// The worker's lease was lost (expired, stolen, or fence mismatch) while a job ran.
    #[error("Lease lost for job {job_id}: {reason}")]
    LeaseLost {
        /// Job whose lease was lost.
        job_id: Uuid,
        /// Why renewal failed.
        reason: String,
    },

    #[error("File I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Storage backend error: {0}")]
    Backend(String),
}

/// Asynchronous persistence port for job specifications, single-runner lease
/// claims, fencing tokens, budget usage, and human approvals (runtime gap 0032).
///
/// Multi-process deployments use `SqlxJobRegistry` (`tantra_runtime_engine::jobs::sqlx_registry`)
/// backed by atomic SQL `UPDATE ... RETURNING` claims; single-process/dev
/// callers may wrap [`FileJobRegistry`] in [`AsyncFileJobRegistry`], which
/// offloads all filesystem I/O onto Tokio's blocking pool.
#[async_trait]
pub trait JobRegistry: Send + Sync {
    /// Registers a new job specification.
    async fn add_job(&self, spec: JobSpec) -> Result<Uuid, RegistryError>;

    /// Registers `spec` only if the pending-job counts for `cap` are still under
    /// their limits, atomically (concurrent callers can never exceed the caps).
    /// Counts jobs in `PendingApproval` whose `kind` metadata equals `cap.kind`
    /// (and, for the session cap, whose `session_id` equals the spec's).
    async fn add_job_capped(&self, spec: JobSpec, cap: &PendingCap) -> Result<Uuid, RegistryError>;

    /// Retrieves a job specification by ID.
    async fn get_job(&self, id: &Uuid) -> Result<Option<JobSpec>, RegistryError>;

    /// Lists all registered jobs, ordered by `created_at` ascending.
    async fn list_jobs(&self) -> Result<Vec<JobSpec>, RegistryError>;

    /// Removes a job specification by ID and returns it.
    async fn remove_job(&self, id: &Uuid) -> Result<JobSpec, RegistryError>;

    /// Pauses an active job.
    async fn pause_job(&self, id: &Uuid) -> Result<(), RegistryError>;

    /// Resumes a paused job.
    async fn resume_job(&self, id: &Uuid) -> Result<(), RegistryError>;

    /// Atomically claims execution of a job, incrementing its monotonic fencing
    /// counter and granting a worker lease valid until `now + ttl`.
    async fn claim_job(
        &self,
        id: &Uuid,
        worker_id: &str,
        ttl: Duration,
        now: DateTime<Utc>,
    ) -> Result<FencingLease, RegistryError>;

    /// Extends an active lease held by `(worker_id, token)`.
    async fn heartbeat_lease(
        &self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        now: DateTime<Utc>,
    ) -> Result<(), RegistryError>;

    /// Releases an active lease held by `(worker_id, token)` and sets the next status.
    async fn release_lease(
        &self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        next_status: JobStatus,
        now: DateTime<Utc>,
    ) -> Result<(), RegistryError>;

    /// Releases the lease after a failed run: counts the failure, stores `error`,
    /// and keeps an `Active` job `Active` until `max_consecutive_failures` is hit
    /// (then `Failed`). Returns the resulting status. Fenced by `(worker_id, token)`.
    async fn release_lease_failed(
        &self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        error: &str,
        now: DateTime<Utc>,
    ) -> Result<JobStatus, RegistryError>;

    /// Merges incremental resource usage and transitions to `PendingApproval`
    /// when budgets are exceeded or `approval_policy == ApprovalPolicy::Manual`.
    async fn record_usage(
        &self,
        id: &Uuid,
        additional_usage: &BudgetUsage,
        now: DateTime<Utc>,
    ) -> Result<JobStatus, RegistryError>;

    /// Clears expired leases (crashed/stalled workers). Each affected job counts one
    /// failed attempt and returns to `Active`, or becomes `Failed` once
    /// `max_consecutive_failures` is reached.
    async fn sweep_expired_leases(&self, now: DateTime<Utc>) -> Result<Vec<Uuid>, RegistryError>;

    /// Returns all jobs currently in `PendingApproval`.
    async fn approvals_queue(&self) -> Result<Vec<JobSpec>, RegistryError>;

    /// Approves a `PendingApproval` job, returning it to `Active`.
    async fn approve_job(&self, id: &Uuid) -> Result<(), RegistryError>;
}

/// Persistent file-based registry storing job specifications in JSON format.
///
/// Updates are atomic: serialized to a temporary sibling file (`jobs.json.tmp`)
/// and renamed over the destination to prevent corruption during crashes.
pub struct FileJobRegistry {
    path: PathBuf,
    jobs: HashMap<Uuid, JobSpec>,
}

impl FileJobRegistry {
    /// Loads the registry from `path`, creating parent directories and an empty registry if missing.
    pub fn load_or_create(path: impl Into<PathBuf>) -> Result<Self, RegistryError> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        if !path.exists() {
            let registry = Self {
                path,
                jobs: HashMap::new(),
            };
            registry.save()?;
            return Ok(registry);
        }

        let content = fs::read_to_string(&path)?;
        let items: Vec<JobSpec> = if content.trim().is_empty() {
            Vec::new()
        } else {
            serde_json::from_str(&content)?
        };

        let mut jobs = HashMap::new();
        for item in items {
            jobs.insert(item.id, item);
        }

        Ok(Self { path, jobs })
    }

    /// Path to the backing storage file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Atomically writes the entire registry to disk.
    pub fn save(&self) -> Result<(), RegistryError> {
        let mut list: Vec<&JobSpec> = self.jobs.values().collect();
        list.sort_by_key(|a| a.created_at);

        let json = serde_json::to_string_pretty(&list)?;
        let tmp_path = self.path.with_extension("json.tmp");

        let mut file = File::create(&tmp_path)?;
        file.write_all(json.as_bytes())?;
        file.flush()?;
        file.sync_all()?;

        fs::rename(&tmp_path, &self.path)?;
        Ok(())
    }

    /// Registers a new job specification and flushes to disk.
    pub fn add_job(&mut self, spec: JobSpec) -> Result<Uuid, RegistryError> {
        if self.jobs.values().any(|j| j.name == spec.name) {
            return Err(RegistryError::JobAlreadyExists(spec.name));
        }
        let id = spec.id;
        self.jobs.insert(id, spec);
        self.save()?;
        Ok(id)
    }

    /// Registers `spec` if the pending caps in `cap` allow it (see [`JobRegistry::add_job_capped`]).
    pub fn add_job_capped(
        &mut self,
        spec: JobSpec,
        cap: &PendingCap,
    ) -> Result<Uuid, RegistryError> {
        let pending = |j: &&JobSpec| {
            j.status == JobStatus::PendingApproval
                && j.metadata.get(META_KIND).map(String::as_str) == Some(cap.kind.as_str())
        };
        if self.jobs.values().filter(pending).count() >= cap.max_total {
            return Err(RegistryError::CapExceeded {
                scope: CapScope::Total,
                limit: cap.max_total,
            });
        }
        if let Some(session) = spec.metadata.get(META_SESSION_ID) {
            let in_session = self
                .jobs
                .values()
                .filter(pending)
                .filter(|j| j.metadata.get(META_SESSION_ID) == Some(session))
                .count();
            if in_session >= cap.max_per_session {
                return Err(RegistryError::CapExceeded {
                    scope: CapScope::Session,
                    limit: cap.max_per_session,
                });
            }
        }
        self.add_job(spec)
    }

    /// Retrieves an immutable reference to a job specification by ID.
    pub fn get_job(&self, id: &Uuid) -> Option<&JobSpec> {
        self.jobs.get(id)
    }

    /// Retrieves a mutable reference to a job specification by ID.
    pub fn get_job_mut(&mut self, id: &Uuid) -> Option<&mut JobSpec> {
        self.jobs.get_mut(id)
    }

    /// Returns a list of all registered jobs, sorted by creation timestamp.
    pub fn list_jobs(&self) -> Vec<JobSpec> {
        let mut all: Vec<JobSpec> = self.jobs.values().cloned().collect();
        all.sort_by_key(|a| a.created_at);
        all
    }

    /// Removes a job specification by ID.
    pub fn remove_job(&mut self, id: &Uuid) -> Result<JobSpec, RegistryError> {
        let removed = self
            .jobs
            .remove(id)
            .ok_or(RegistryError::JobNotFound(*id))?;
        self.save()?;
        Ok(removed)
    }

    /// Pauses an active job.
    pub fn pause_job(&mut self, id: &Uuid) -> Result<(), RegistryError> {
        let job = self
            .jobs
            .get_mut(id)
            .ok_or(RegistryError::JobNotFound(*id))?;
        job.status = JobStatus::Paused;
        job.enabled = false;
        self.save()
    }

    /// Resumes a paused job.
    pub fn resume_job(&mut self, id: &Uuid) -> Result<(), RegistryError> {
        let job = self
            .jobs
            .get_mut(id)
            .ok_or(RegistryError::JobNotFound(*id))?;
        job.status = JobStatus::Active;
        job.enabled = true;
        self.save()
    }

    /// Claims execution of a job by granting a new worker lease with an incremented fencing token.
    pub fn claim_job(
        &mut self,
        id: &Uuid,
        worker_id: &str,
        ttl: std::time::Duration,
        now: DateTime<Utc>,
    ) -> Result<FencingLease, RegistryError> {
        let job = self
            .jobs
            .get_mut(id)
            .ok_or(RegistryError::JobNotFound(*id))?;

        if job.status == JobStatus::Paused {
            return Err(RegistryError::InvalidState(format!(
                "Cannot claim paused job {id}"
            )));
        }
        if job.status == JobStatus::PendingApproval {
            return Err(RegistryError::InvalidState(format!(
                "Job {id} requires human approval before execution"
            )));
        }

        // Check if existing lease is still valid
        if let Some(existing) = &job.active_lease {
            if !existing.is_expired(now) {
                return Err(RegistryError::InvalidState(format!(
                    "Job {id} is currently claimed by worker '{}' until {}",
                    existing.worker_id, existing.expires_at
                )));
            }
        }

        job.fencing_counter = job.fencing_counter.saturating_add(1);
        let lease = FencingLease::grant(*id, worker_id, job.fencing_counter, ttl, now);
        job.active_lease = Some(lease.clone());
        job.last_run_at = Some(now);

        self.save()?;
        Ok(lease)
    }

    /// Heartbeats an active lease to extend its expiration.
    pub fn heartbeat_lease(
        &mut self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        now: DateTime<Utc>,
    ) -> Result<(), RegistryError> {
        let job = self
            .jobs
            .get_mut(id)
            .ok_or(RegistryError::JobNotFound(*id))?;

        let lease = job
            .active_lease
            .as_mut()
            .ok_or(FencingError::NoActiveLease(*id))?;

        lease.validate(worker_id, token, now)?;
        lease.heartbeat(now)?;

        self.save()
    }

    /// Releases an active worker lease and updates the job's terminal or resting status.
    pub fn release_lease(
        &mut self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        next_status: JobStatus,
        now: DateTime<Utc>,
    ) -> Result<(), RegistryError> {
        let job = self
            .jobs
            .get_mut(id)
            .ok_or(RegistryError::JobNotFound(*id))?;

        if let Some(lease) = &job.active_lease {
            lease.validate(worker_id, token, now)?;
        } else {
            return Err(RegistryError::Lease(FencingError::NoActiveLease(*id)));
        }

        job.active_lease = None;
        job.status = next_status;
        if next_status != JobStatus::Failed {
            job.record_success();
        }

        self.save()
    }

    /// Releases the lease after a failed run (see [`JobRegistry::release_lease_failed`]).
    pub fn release_lease_failed(
        &mut self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        error: &str,
        now: DateTime<Utc>,
    ) -> Result<JobStatus, RegistryError> {
        let job = self
            .jobs
            .get_mut(id)
            .ok_or(RegistryError::JobNotFound(*id))?;
        match &job.active_lease {
            Some(lease) => lease.validate(worker_id, token, now)?,
            None => return Err(RegistryError::Lease(FencingError::NoActiveLease(*id))),
        }
        job.active_lease = None;
        job.record_failure(error);
        let status = job.status;
        self.save()?;
        Ok(status)
    }

    /// Records resource usage and checks if the job's budget is exceeded.
    ///
    /// If budget is exceeded or approval policy is manual, the job status transitions to `PendingApproval`.
    pub fn record_usage(
        &mut self,
        id: &Uuid,
        additional_usage: &BudgetUsage,
        now: DateTime<Utc>,
    ) -> Result<JobStatus, RegistryError> {
        let job = self
            .jobs
            .get_mut(id)
            .ok_or(RegistryError::JobNotFound(*id))?;

        job.usage.merge(additional_usage, now);

        if let Err(_exceeded) = job.budgets.validate(&job.usage) {
            job.status = JobStatus::PendingApproval;
        } else if job.approval_policy == ApprovalPolicy::Manual {
            job.status = JobStatus::PendingApproval;
        }

        let status = job.status;
        self.save()?;
        Ok(status)
    }

    /// Sweeps all jobs with expired leases, counting one failed attempt each.
    /// Returns the list of recovered job IDs.
    pub fn sweep_expired_leases(&mut self, now: DateTime<Utc>) -> Result<Vec<Uuid>, RegistryError> {
        let mut swept = Vec::new();
        for job in self.jobs.values_mut() {
            if let Some(lease) = &job.active_lease {
                if lease.is_expired(now) {
                    swept.push(job.id);
                    job.active_lease = None;
                    job.record_failure(EXPIRED_LEASE_ERROR);
                }
            }
        }
        if !swept.is_empty() {
            self.save()?;
        }
        Ok(swept)
    }

    /// Returns all jobs currently in the `PendingApproval` queue.
    pub fn approvals_queue(&self) -> Vec<JobSpec> {
        self.jobs
            .values()
            .filter(|j| j.status == JobStatus::PendingApproval)
            .cloned()
            .collect()
    }

    /// Approves a job in `PendingApproval`, returning it to `Active`.
    pub fn approve_job(&mut self, id: &Uuid) -> Result<(), RegistryError> {
        let job = self
            .jobs
            .get_mut(id)
            .ok_or(RegistryError::JobNotFound(*id))?;
        if job.status != JobStatus::PendingApproval {
            return Err(RegistryError::InvalidState(format!(
                "Job {id} is not in PendingApproval status (current: {})",
                job.status
            )));
        }
        job.status = JobStatus::Active;
        self.save()
    }
}

/// Async single-process/dev wrapper over [`FileJobRegistry`] that offloads every
/// filesystem operation to `tokio::task::spawn_blocking`, keeping Tokio worker
/// threads free of blocking I/O (runtime gap 0032).
#[derive(Clone)]
pub struct AsyncFileJobRegistry {
    inner: Arc<Mutex<FileJobRegistry>>,
}

impl AsyncFileJobRegistry {
    /// Loads or creates a file-backed registry on Tokio's blocking pool.
    pub async fn load_or_create(path: impl Into<PathBuf>) -> Result<Self, RegistryError> {
        let path = path.into();
        let registry = tokio::task::spawn_blocking(move || FileJobRegistry::load_or_create(path))
            .await
            .map_err(|e| RegistryError::Backend(format!("blocking task failed: {e}")))??;
        Ok(Self {
            inner: Arc::new(Mutex::new(registry)),
        })
    }

    /// Wraps an already-opened [`FileJobRegistry`] handle.
    pub fn from_shared(inner: Arc<Mutex<FileJobRegistry>>) -> Self {
        Self { inner }
    }

    async fn run_blocking<F, T>(&self, op: F) -> Result<T, RegistryError>
    where
        F: FnOnce(&mut FileJobRegistry) -> Result<T, RegistryError> + Send + 'static,
        T: Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
            op(&mut guard)
        })
        .await
        .map_err(|e| RegistryError::Backend(format!("blocking task failed: {e}")))?
    }
}

#[async_trait]
impl JobRegistry for AsyncFileJobRegistry {
    async fn add_job(&self, spec: JobSpec) -> Result<Uuid, RegistryError> {
        self.run_blocking(move |reg| reg.add_job(spec)).await
    }

    async fn add_job_capped(&self, spec: JobSpec, cap: &PendingCap) -> Result<Uuid, RegistryError> {
        let cap = cap.clone();
        self.run_blocking(move |reg| reg.add_job_capped(spec, &cap))
            .await
    }

    async fn get_job(&self, id: &Uuid) -> Result<Option<JobSpec>, RegistryError> {
        let id = *id;
        self.run_blocking(move |reg| Ok(reg.get_job(&id).cloned()))
            .await
    }

    async fn list_jobs(&self) -> Result<Vec<JobSpec>, RegistryError> {
        self.run_blocking(|reg| Ok(reg.list_jobs())).await
    }

    async fn remove_job(&self, id: &Uuid) -> Result<JobSpec, RegistryError> {
        let id = *id;
        self.run_blocking(move |reg| reg.remove_job(&id)).await
    }

    async fn pause_job(&self, id: &Uuid) -> Result<(), RegistryError> {
        let id = *id;
        self.run_blocking(move |reg| reg.pause_job(&id)).await
    }

    async fn resume_job(&self, id: &Uuid) -> Result<(), RegistryError> {
        let id = *id;
        self.run_blocking(move |reg| reg.resume_job(&id)).await
    }

    async fn claim_job(
        &self,
        id: &Uuid,
        worker_id: &str,
        ttl: Duration,
        now: DateTime<Utc>,
    ) -> Result<FencingLease, RegistryError> {
        let id = *id;
        let worker_id = worker_id.to_string();
        self.run_blocking(move |reg| reg.claim_job(&id, &worker_id, ttl, now))
            .await
    }

    async fn heartbeat_lease(
        &self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        now: DateTime<Utc>,
    ) -> Result<(), RegistryError> {
        let id = *id;
        let worker_id = worker_id.to_string();
        self.run_blocking(move |reg| reg.heartbeat_lease(&id, &worker_id, token, now))
            .await
    }

    async fn release_lease(
        &self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        next_status: JobStatus,
        now: DateTime<Utc>,
    ) -> Result<(), RegistryError> {
        let id = *id;
        let worker_id = worker_id.to_string();
        self.run_blocking(move |reg| reg.release_lease(&id, &worker_id, token, next_status, now))
            .await
    }

    async fn release_lease_failed(
        &self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        error: &str,
        now: DateTime<Utc>,
    ) -> Result<JobStatus, RegistryError> {
        let id = *id;
        let worker_id = worker_id.to_string();
        let error = error.to_string();
        self.run_blocking(move |reg| reg.release_lease_failed(&id, &worker_id, token, &error, now))
            .await
    }

    async fn record_usage(
        &self,
        id: &Uuid,
        additional_usage: &BudgetUsage,
        now: DateTime<Utc>,
    ) -> Result<JobStatus, RegistryError> {
        let id = *id;
        let usage = additional_usage.clone();
        self.run_blocking(move |reg| reg.record_usage(&id, &usage, now))
            .await
    }

    async fn sweep_expired_leases(&self, now: DateTime<Utc>) -> Result<Vec<Uuid>, RegistryError> {
        self.run_blocking(move |reg| reg.sweep_expired_leases(now))
            .await
    }

    async fn approvals_queue(&self) -> Result<Vec<JobSpec>, RegistryError> {
        self.run_blocking(|reg| Ok(reg.approvals_queue())).await
    }

    async fn approve_job(&self, id: &Uuid) -> Result<(), RegistryError> {
        let id = *id;
        self.run_blocking(move |reg| reg.approve_job(&id)).await
    }
}

//! Multi-process SQLx job registry with atomic single-runner lease claims
//! (runtime gap 0032).
//!
//! Backed by migration `015_jobs` (`scheduled_jobs`) on both SQLite and
//! PostgreSQL. Claims use a single atomic
//! `UPDATE ... WHERE (lease_expires_at_ms IS NULL OR lease_expires_at_ms <= $now)
//! RETURNING fencing_counter`, so two processes racing on the same database
//! never both claim the same job and fencing tokens are strictly monotonic.

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tantra_runtime_jobs::{
    ApprovalPolicy, BudgetUsage, FencingError, FencingLease, JobRegistry, JobSpec, JobStatus,
    RegistryError,
};
use uuid::Uuid;

use crate::{Database, with_executor};

const COLUMNS: &str = "id, name, status, enabled, fencing_counter, lease_id, lease_worker_id, \
    lease_granted_at, lease_expires_at, lease_ttl_secs, created_at, last_run_at, next_run_at, \
    spec_json";

fn db_err(e: sqlx::Error) -> RegistryError {
    RegistryError::Backend(e.to_string())
}

fn status_as_str(status: JobStatus) -> &'static str {
    match status {
        JobStatus::Active => "Active",
        JobStatus::Paused => "Paused",
        JobStatus::PendingApproval => "PendingApproval",
        JobStatus::Completed => "Completed",
        JobStatus::Failed => "Failed",
    }
}

fn parse_status(raw: &str) -> Result<JobStatus, RegistryError> {
    match raw {
        "Active" => Ok(JobStatus::Active),
        "Paused" => Ok(JobStatus::Paused),
        "PendingApproval" => Ok(JobStatus::PendingApproval),
        "Completed" => Ok(JobStatus::Completed),
        "Failed" => Ok(JobStatus::Failed),
        other => Err(RegistryError::Backend(format!(
            "unknown stored job status: {other}"
        ))),
    }
}

fn from_row<R>(row: &R) -> Result<JobSpec, RegistryError>
where
    R: sqlx::Row,
    for<'a> &'a str: sqlx::ColumnIndex<R>,
    String: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<String>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    i32: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    i64: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<i64>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    DateTime<Utc>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<DateTime<Utc>>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
{
    let id_str: String = row.try_get("id").map_err(db_err)?;
    let job_id = Uuid::parse_str(&id_str)
        .map_err(|e| RegistryError::Backend(format!("invalid job uuid '{id_str}': {e}")))?;
    let spec_json: String = row.try_get("spec_json").map_err(db_err)?;
    let mut spec: JobSpec = serde_json::from_str(&spec_json)?;

    // Authoritative relational columns always win over cached JSON fields.
    spec.id = job_id;
    spec.name = row.try_get("name").map_err(db_err)?;
    let status_str: String = row.try_get("status").map_err(db_err)?;
    spec.status = parse_status(&status_str)?;
    let enabled_i: i32 = row.try_get("enabled").map_err(db_err)?;
    spec.enabled = enabled_i != 0;
    let fencing_i: i64 = row.try_get("fencing_counter").map_err(db_err)?;
    spec.fencing_counter = fencing_i.max(0) as u64;
    spec.created_at = row.try_get("created_at").map_err(db_err)?;
    spec.last_run_at = row.try_get("last_run_at").map_err(db_err)?;
    spec.next_run_at = row.try_get("next_run_at").map_err(db_err)?;

    let lease_id_opt: Option<String> = row.try_get("lease_id").map_err(db_err)?;
    let lease_worker_opt: Option<String> = row.try_get("lease_worker_id").map_err(db_err)?;
    let lease_granted_opt: Option<DateTime<Utc>> =
        row.try_get("lease_granted_at").map_err(db_err)?;
    let lease_expires_opt: Option<DateTime<Utc>> =
        row.try_get("lease_expires_at").map_err(db_err)?;
    let lease_ttl_opt: Option<i64> = row.try_get("lease_ttl_secs").map_err(db_err)?;

    spec.active_lease = match (
        lease_id_opt,
        lease_worker_opt,
        lease_granted_opt,
        lease_expires_opt,
        lease_ttl_opt,
    ) {
        (Some(lid), Some(worker_id), Some(granted_at), Some(expires_at), Some(ttl_secs)) => {
            let lease_id = Uuid::parse_str(&lid)
                .map_err(|e| RegistryError::Backend(format!("invalid lease uuid '{lid}': {e}")))?;
            Some(FencingLease {
                job_id,
                lease_id,
                worker_id,
                fencing_token: spec.fencing_counter,
                granted_at,
                expires_at,
                ttl_secs: ttl_secs.max(1) as u64,
            })
        }
        _ => None,
    };

    Ok(spec)
}

/// SQLx-backed [`JobRegistry`] over PostgreSQL or SQLite (`scheduled_jobs`).
#[derive(Debug, Clone)]
pub struct SqlxJobRegistry {
    db: Database,
}

impl SqlxJobRegistry {
    /// Binds to an already-migrated [`Database`] handle.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }

    async fn fetch_one_opt(&self, id: &Uuid) -> Result<Option<JobSpec>, RegistryError> {
        let sql = format!("SELECT {COLUMNS} FROM scheduled_jobs WHERE id = $1");
        let id_str = id.to_string();
        match &self.db {
            Database::Postgres(p) => sqlx::query(&sql)
                .bind(&id_str)
                .fetch_optional(p)
                .await
                .map_err(db_err)?
                .map(|r| from_row(&r))
                .transpose(),
            Database::Sqlite(p) => sqlx::query(&sql)
                .bind(&id_str)
                .fetch_optional(p)
                .await
                .map_err(db_err)?
                .map(|r| from_row(&r))
                .transpose(),
        }
    }

    async fn fetch_many(&self, sql: &str) -> Result<Vec<JobSpec>, RegistryError> {
        let mut out = Vec::new();
        match &self.db {
            Database::Postgres(p) => {
                for r in sqlx::query(sql).fetch_all(p).await.map_err(db_err)? {
                    out.push(from_row(&r)?);
                }
            }
            Database::Sqlite(p) => {
                for r in sqlx::query(sql).fetch_all(p).await.map_err(db_err)? {
                    out.push(from_row(&r)?);
                }
            }
        }
        Ok(out)
    }
}

#[async_trait]
impl JobRegistry for SqlxJobRegistry {
    async fn add_job(&self, spec: JobSpec) -> Result<Uuid, RegistryError> {
        let id = spec.id;
        let id_str = id.to_string();
        let name = spec.name.clone();
        let status = status_as_str(spec.status);
        let enabled: i32 = if spec.enabled { 1 } else { 0 };
        let fencing_counter = spec.fencing_counter as i64;
        let (lease_id, lease_worker, lease_granted, lease_expires, lease_expires_ms, lease_ttl) =
            match &spec.active_lease {
                Some(l) => (
                    Some(l.lease_id.to_string()),
                    Some(l.worker_id.clone()),
                    Some(l.granted_at),
                    Some(l.expires_at),
                    Some(l.expires_at.timestamp_millis()),
                    Some(l.ttl_secs as i64),
                ),
                None => (None, None, None, None, None, None),
            };
        let spec_json = serde_json::to_string(&spec)?;

        let res = with_executor!(&self.db, |ex| {
            sqlx::query(
                "INSERT INTO scheduled_jobs (
                    id, name, status, enabled, fencing_counter,
                    lease_id, lease_worker_id, lease_granted_at, lease_expires_at,
                    lease_expires_at_ms, lease_ttl_secs,
                    created_at, last_run_at, next_run_at, spec_json
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
            )
            .bind(&id_str)
            .bind(&name)
            .bind(status)
            .bind(enabled)
            .bind(fencing_counter)
            .bind(lease_id)
            .bind(lease_worker)
            .bind(lease_granted)
            .bind(lease_expires)
            .bind(lease_expires_ms)
            .bind(lease_ttl)
            .bind(spec.created_at)
            .bind(spec.last_run_at)
            .bind(spec.next_run_at)
            .bind(&spec_json)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        });

        match res {
            Ok(_) => Ok(id),
            Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                Err(RegistryError::JobAlreadyExists(name))
            }
            Err(e) => Err(db_err(e)),
        }
    }

    async fn get_job(&self, id: &Uuid) -> Result<Option<JobSpec>, RegistryError> {
        self.fetch_one_opt(id).await
    }

    async fn list_jobs(&self) -> Result<Vec<JobSpec>, RegistryError> {
        let sql = format!("SELECT {COLUMNS} FROM scheduled_jobs ORDER BY created_at ASC, id ASC");
        self.fetch_many(&sql).await
    }

    async fn remove_job(&self, id: &Uuid) -> Result<JobSpec, RegistryError> {
        let existing = self
            .fetch_one_opt(id)
            .await?
            .ok_or(RegistryError::JobNotFound(*id))?;
        let id_str = id.to_string();
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query("DELETE FROM scheduled_jobs WHERE id = $1")
                .bind(&id_str)
                .execute(ex)
                .await
                .map(|r| r.rows_affected())
        })
        .map_err(db_err)?;
        if affected == 0 {
            return Err(RegistryError::JobNotFound(*id));
        }
        Ok(existing)
    }

    async fn pause_job(&self, id: &Uuid) -> Result<(), RegistryError> {
        let id_str = id.to_string();
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query("UPDATE scheduled_jobs SET status = 'Paused', enabled = 0 WHERE id = $1")
                .bind(&id_str)
                .execute(ex)
                .await
                .map(|r| r.rows_affected())
        })
        .map_err(db_err)?;
        if affected == 0 {
            return Err(RegistryError::JobNotFound(*id));
        }
        Ok(())
    }

    async fn resume_job(&self, id: &Uuid) -> Result<(), RegistryError> {
        let id_str = id.to_string();
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query("UPDATE scheduled_jobs SET status = 'Active', enabled = 1 WHERE id = $1")
                .bind(&id_str)
                .execute(ex)
                .await
                .map(|r| r.rows_affected())
        })
        .map_err(db_err)?;
        if affected == 0 {
            return Err(RegistryError::JobNotFound(*id));
        }
        Ok(())
    }

    async fn claim_job(
        &self,
        id: &Uuid,
        worker_id: &str,
        ttl: Duration,
        now: DateTime<Utc>,
    ) -> Result<FencingLease, RegistryError> {
        let ttl_secs = ttl.as_secs().max(1);
        let expires_at = now + chrono::Duration::seconds(ttl_secs as i64);
        let now_ms = now.timestamp_millis();
        let expires_ms = expires_at.timestamp_millis();
        let lease_id = Uuid::new_v4();
        let lease_id_str = lease_id.to_string();
        let id_str = id.to_string();

        // Single atomic conditional update: at most one concurrent caller wins,
        // and the database guarantees strictly monotonic `fencing_counter`.
        let sql = "UPDATE scheduled_jobs \
             SET fencing_counter = fencing_counter + 1, \
                 lease_id = $1, \
                 lease_worker_id = $2, \
                 lease_granted_at = $3, \
                 lease_expires_at = $4, \
                 lease_expires_at_ms = $5, \
                 lease_ttl_secs = $6, \
                 last_run_at = $3 \
             WHERE id = $7 \
               AND status NOT IN ('Paused', 'PendingApproval') \
               AND (lease_expires_at_ms IS NULL OR lease_expires_at_ms <= $8) \
             RETURNING fencing_counter";

        let counter_opt: Option<i64> = with_executor!(&self.db, |ex| {
            sqlx::query_scalar(sql)
                .bind(&lease_id_str)
                .bind(worker_id)
                .bind(now)
                .bind(expires_at)
                .bind(expires_ms)
                .bind(ttl_secs as i64)
                .bind(&id_str)
                .bind(now_ms)
                .fetch_optional(ex)
                .await
        })
        .map_err(db_err)?;

        if let Some(counter) = counter_opt {
            return Ok(FencingLease {
                job_id: *id,
                lease_id,
                worker_id: worker_id.to_string(),
                fencing_token: counter.max(0) as u64,
                granted_at: now,
                expires_at,
                ttl_secs,
            });
        }

        // Distinguish missing job vs paused/pending/already-claimed.
        let Some(job) = self.fetch_one_opt(id).await? else {
            return Err(RegistryError::JobNotFound(*id));
        };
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
        if let Some(existing) = job.active_lease {
            return Err(RegistryError::InvalidState(format!(
                "Job {id} is currently claimed by worker '{}' until {}",
                existing.worker_id, existing.expires_at
            )));
        }
        Err(RegistryError::InvalidState(format!(
            "Job {id} could not be claimed"
        )))
    }

    async fn heartbeat_lease(
        &self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        now: DateTime<Utc>,
    ) -> Result<(), RegistryError> {
        let job = self
            .fetch_one_opt(id)
            .await?
            .ok_or(RegistryError::JobNotFound(*id))?;
        let lease = job
            .active_lease
            .as_ref()
            .ok_or(FencingError::NoActiveLease(*id))?;
        lease.validate(worker_id, token, now)?;

        let new_expires = now + chrono::Duration::seconds(lease.ttl_secs as i64);
        let new_expires_ms = new_expires.timestamp_millis();
        let now_ms = now.timestamp_millis();
        let id_str = id.to_string();

        // Fenced update: only succeeds if the same worker & token still hold an unexpired lease.
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query(
                "UPDATE scheduled_jobs \
                 SET lease_expires_at = $1, lease_expires_at_ms = $2 \
                 WHERE id = $3 \
                   AND lease_worker_id = $4 \
                   AND fencing_counter = $5 \
                   AND lease_expires_at_ms IS NOT NULL \
                   AND lease_expires_at_ms > $6",
            )
            .bind(new_expires)
            .bind(new_expires_ms)
            .bind(&id_str)
            .bind(worker_id)
            .bind(token as i64)
            .bind(now_ms)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })
        .map_err(db_err)?;

        if affected == 0 {
            // Re-validate to return the exact fencing error after a concurrent race.
            let latest = self
                .fetch_one_opt(id)
                .await?
                .ok_or(RegistryError::JobNotFound(*id))?;
            let latest_lease = latest
                .active_lease
                .as_ref()
                .ok_or(FencingError::NoActiveLease(*id))?;
            latest_lease.validate(worker_id, token, now)?;
        }
        Ok(())
    }

    async fn release_lease(
        &self,
        id: &Uuid,
        worker_id: &str,
        token: u64,
        next_status: JobStatus,
        now: DateTime<Utc>,
    ) -> Result<(), RegistryError> {
        let job = self
            .fetch_one_opt(id)
            .await?
            .ok_or(RegistryError::JobNotFound(*id))?;
        let lease = job
            .active_lease
            .as_ref()
            .ok_or(FencingError::NoActiveLease(*id))?;
        lease.validate(worker_id, token, now)?;

        let final_status = if job.once && next_status == JobStatus::Completed {
            JobStatus::Completed
        } else {
            next_status
        };
        let now_ms = now.timestamp_millis();
        let id_str = id.to_string();

        let affected = with_executor!(&self.db, |ex| {
            sqlx::query(
                "UPDATE scheduled_jobs \
                 SET lease_id = NULL, \
                     lease_worker_id = NULL, \
                     lease_granted_at = NULL, \
                     lease_expires_at = NULL, \
                     lease_expires_at_ms = NULL, \
                     lease_ttl_secs = NULL, \
                     status = $1 \
                 WHERE id = $2 \
                   AND lease_worker_id = $3 \
                   AND fencing_counter = $4 \
                   AND lease_expires_at_ms IS NOT NULL \
                   AND lease_expires_at_ms > $5",
            )
            .bind(status_as_str(final_status))
            .bind(&id_str)
            .bind(worker_id)
            .bind(token as i64)
            .bind(now_ms)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })
        .map_err(db_err)?;

        if affected == 0 {
            let latest = self
                .fetch_one_opt(id)
                .await?
                .ok_or(RegistryError::JobNotFound(*id))?;
            let latest_lease = latest
                .active_lease
                .as_ref()
                .ok_or(FencingError::NoActiveLease(*id))?;
            latest_lease.validate(worker_id, token, now)?;
        }
        Ok(())
    }

    async fn record_usage(
        &self,
        id: &Uuid,
        additional_usage: &BudgetUsage,
        now: DateTime<Utc>,
    ) -> Result<JobStatus, RegistryError> {
        let mut job = self
            .fetch_one_opt(id)
            .await?
            .ok_or(RegistryError::JobNotFound(*id))?;
        job.usage.merge(additional_usage, now);

        if job.budgets.validate(&job.usage).is_err()
            || job.approval_policy == ApprovalPolicy::Manual
        {
            job.status = JobStatus::PendingApproval;
        }
        let status = job.status;
        let spec_json = serde_json::to_string(&job)?;
        let id_str = id.to_string();

        let affected = with_executor!(&self.db, |ex| {
            sqlx::query("UPDATE scheduled_jobs SET status = $1, spec_json = $2 WHERE id = $3")
                .bind(status_as_str(status))
                .bind(&spec_json)
                .bind(&id_str)
                .execute(ex)
                .await
                .map(|r| r.rows_affected())
        })
        .map_err(db_err)?;

        if affected == 0 {
            return Err(RegistryError::JobNotFound(*id));
        }
        Ok(status)
    }

    async fn sweep_expired_leases(&self, now: DateTime<Utc>) -> Result<Vec<Uuid>, RegistryError> {
        let now_ms = now.timestamp_millis();
        let ids: Vec<String> = with_executor!(&self.db, |ex| {
            sqlx::query_scalar(
                "UPDATE scheduled_jobs \
                 SET lease_id = NULL, \
                     lease_worker_id = NULL, \
                     lease_granted_at = NULL, \
                     lease_expires_at = NULL, \
                     lease_expires_at_ms = NULL, \
                     lease_ttl_secs = NULL, \
                     status = CASE WHEN status = 'Active' THEN 'Failed' ELSE status END \
                 WHERE lease_expires_at_ms IS NOT NULL \
                   AND lease_expires_at_ms <= $1 \
                 RETURNING id",
            )
            .bind(now_ms)
            .fetch_all(ex)
            .await
        })
        .map_err(db_err)?;

        ids.into_iter()
            .map(|s| {
                Uuid::parse_str(&s)
                    .map_err(|e| RegistryError::Backend(format!("invalid job uuid '{s}': {e}")))
            })
            .collect()
    }

    async fn approvals_queue(&self) -> Result<Vec<JobSpec>, RegistryError> {
        let sql = format!(
            "SELECT {COLUMNS} FROM scheduled_jobs \
             WHERE status = 'PendingApproval' ORDER BY created_at ASC, id ASC"
        );
        self.fetch_many(&sql).await
    }

    async fn approve_job(&self, id: &Uuid) -> Result<(), RegistryError> {
        let id_str = id.to_string();
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query(
                "UPDATE scheduled_jobs SET status = 'Active' \
                 WHERE id = $1 AND status = 'PendingApproval'",
            )
            .bind(&id_str)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })
        .map_err(db_err)?;

        if affected == 0 {
            let job = self
                .fetch_one_opt(id)
                .await?
                .ok_or(RegistryError::JobNotFound(*id))?;
            return Err(RegistryError::InvalidState(format!(
                "Job {id} is not in PendingApproval status (current: {})",
                job.status
            )));
        }
        Ok(())
    }
}

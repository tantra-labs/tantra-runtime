//! Multi-process SQLx job registry & worker tests (runtime gap 0032):
//! - Two independent `SqlxJobRegistry` instances over one SQLite file racing
//!   concurrently on `claim_job` -> exactly one wins.
//! - Monotonic fencing counters across release and lease expiry; stale workers
//!   cannot heartbeat or release.
//! - Multi-worker `JobWorker` race executes a job handler strictly once.
//! - Restart round-trip, budget breach -> `PendingApproval`, `approve_job`, and
//!   `sweep_expired_leases`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::{TimeZone, Utc};
use rust_decimal_macros::dec;
use tantra_runtime_jobs::{
    BudgetUsage, CronSchedule, FencingError, JobBudgets, JobRegistry, JobSpec, JobStatus,
    JobWorker, RegistryError, WorkerOutcome,
};
use tantra_runtime_persistence::{Database, SqlxJobRegistry, migrate};

async fn shared_sqlite_pair() -> (SqlxJobRegistry, SqlxJobRegistry, String, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("tantra-jobs-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("sqlite://{}", dir.join("jobs.db").display());
    let db1 = Database::connect(&url).await.unwrap();
    migrate(&db1).await.unwrap();
    let db2 = Database::connect(&url).await.unwrap();
    (
        SqlxJobRegistry::new(&db1),
        SqlxJobRegistry::new(&db2),
        url,
        dir,
    )
}

fn t0() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 5, 4, 0, 0).unwrap()
}

#[tokio::test]
async fn two_registries_over_one_sqlite_file_claim_exclusively_with_monotonic_fencing() {
    let (reg_a, reg_b, _url, dir) = shared_sqlite_pair().await;

    let spec = JobSpec::new(
        "pre_open_ingest",
        CronSchedule::new("45 8 * * 1-5").unwrap(),
    )
    .with_goal("Daily NSE price-band ingest");
    let job_id = reg_a.add_job(spec).await.unwrap();

    // Concurrent race from two separate DB pools pointing at the same SQLite file.
    let (res_a, res_b) = tokio::join!(
        reg_a.claim_job(&job_id, "replica-a", Duration::from_secs(30), t0()),
        reg_b.claim_job(&job_id, "replica-b", Duration::from_secs(30), t0()),
    );

    let (winner_reg, loser_reg, lease1) = match (res_a, res_b) {
        (Ok(l), Err(RegistryError::InvalidState(_))) => (&reg_a, &reg_b, l),
        (Err(RegistryError::InvalidState(_)), Ok(l)) => (&reg_b, &reg_a, l),
        (a, b) => panic!("expected exactly one winner and one InvalidState, got a={a:?}, b={b:?}"),
    };
    assert_eq!(lease1.fencing_token, 1);

    // Loser cannot heartbeat or release the winner's lease.
    let wrong_worker = if lease1.worker_id == "replica-a" {
        "replica-b"
    } else {
        "replica-a"
    };
    let hb_err = loser_reg
        .heartbeat_lease(
            &job_id,
            wrong_worker,
            1,
            t0() + chrono::Duration::seconds(5),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        hb_err,
        RegistryError::Lease(FencingError::WorkerMismatch { .. })
    ));

    // Winner heartbeats successfully and extends expiry.
    winner_reg
        .heartbeat_lease(
            &job_id,
            &lease1.worker_id,
            1,
            t0() + chrono::Duration::seconds(10),
        )
        .await
        .unwrap();

    // After the extended lease expires (t0 + 40s), the other registry can reclaim
    // with a strictly higher fencing token (2).
    let after_expiry = t0() + chrono::Duration::seconds(45);
    let lease2 = loser_reg
        .claim_job(&job_id, wrong_worker, Duration::from_secs(30), after_expiry)
        .await
        .unwrap();
    assert_eq!(lease2.fencing_token, 2);

    // Stale holder (token 1) is rejected on release.
    let stale_release = winner_reg
        .release_lease(
            &job_id,
            &lease1.worker_id,
            1,
            JobStatus::Active,
            after_expiry + chrono::Duration::seconds(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        stale_release,
        RegistryError::Lease(
            FencingError::WorkerMismatch { .. } | FencingError::TokenMismatch { .. }
        )
    ));

    // Current holder (token 2) releases cleanly; next claim gets token 3.
    loser_reg
        .release_lease(
            &job_id,
            wrong_worker,
            2,
            JobStatus::Active,
            after_expiry + chrono::Duration::seconds(2),
        )
        .await
        .unwrap();

    let lease3 = winner_reg
        .claim_job(
            &job_id,
            &lease1.worker_id,
            Duration::from_secs(30),
            after_expiry + chrono::Duration::seconds(3),
        )
        .await
        .unwrap();
    assert_eq!(lease3.fencing_token, 3);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn multi_worker_run_claimed_executes_exactly_once() {
    let (reg_a, reg_b, _url, dir) = shared_sqlite_pair().await;
    let spec = JobSpec::new("sweep_job", CronSchedule::new("30 9 * * 1-5").unwrap());
    let job_id = reg_a.add_job(spec).await.unwrap();

    let worker_a = JobWorker::new(Arc::new(reg_a), "worker-a", Duration::from_secs(60));
    let worker_b = JobWorker::new(Arc::new(reg_b), "worker-b", Duration::from_secs(60));
    let runs = Arc::new(AtomicUsize::new(0));

    let runs_a = Arc::clone(&runs);
    let runs_b = Arc::clone(&runs);
    let (out_a, out_b) = tokio::join!(
        worker_a.run_claimed(&job_id, t0(), move |lease| async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            runs_a.fetch_add(1, Ordering::SeqCst);
            Ok::<u64, ()>(lease.fencing_token)
        }),
        worker_b.run_claimed(&job_id, t0(), move |lease| async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            runs_b.fetch_add(1, Ordering::SeqCst);
            Ok::<u64, ()>(lease.fencing_token)
        }),
    );

    let a = out_a.unwrap().unwrap();
    let b = out_b.unwrap().unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert!(matches!(
        (a, b),
        (
            WorkerOutcome::Executed { value: 1, .. },
            WorkerOutcome::AlreadyClaimed
        ) | (
            WorkerOutcome::AlreadyClaimed,
            WorkerOutcome::Executed { value: 1, .. }
        )
    ));

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sqlx_job_registry_survives_restart_approvals_and_expired_sweep() {
    let (reg_a, _reg_b, url, dir) = shared_sqlite_pair().await;
    let spec = JobSpec::new("budgeted_job", CronSchedule::new("0 10 * * 1-5").unwrap())
        .with_budgets(JobBudgets::new().with_max_inr(dec!(100)));
    let job_id = reg_a.add_job(spec).await.unwrap();

    // Duplicate name rejected.
    let dup = JobSpec::new("budgeted_job", CronSchedule::new("0 10 * * 1-5").unwrap());
    assert!(matches!(
        reg_a.add_job(dup).await,
        Err(RegistryError::JobAlreadyExists(_))
    ));

    // Exceed budget -> PendingApproval persists across reconnect.
    let mut usage = BudgetUsage::new();
    usage.record_inr_cost(dec!(150), t0());
    let status = reg_a.record_usage(&job_id, &usage, t0()).await.unwrap();
    assert_eq!(status, JobStatus::PendingApproval);
    assert_eq!(reg_a.approvals_queue().await.unwrap().len(), 1);
    drop(reg_a);

    // Reconnect from disk.
    let db_reopen = Database::connect(&url).await.unwrap();
    let reg = SqlxJobRegistry::new(&db_reopen);
    assert_eq!(reg.approvals_queue().await.unwrap().len(), 1);
    assert!(matches!(
        reg.claim_job(&job_id, "w1", Duration::from_secs(5), t0())
            .await,
        Err(RegistryError::InvalidState(_))
    ));

    // Approve -> Active -> claim -> expire -> sweep marks Failed.
    reg.approve_job(&job_id).await.unwrap();
    reg.claim_job(&job_id, "w1", Duration::from_secs(5), t0())
        .await
        .unwrap();
    let swept = reg
        .sweep_expired_leases(t0() + chrono::Duration::seconds(10))
        .await
        .unwrap();
    assert_eq!(swept, vec![job_id]);
    let job = reg.get_job(&job_id).await.unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Failed);
    assert!(job.active_lease.is_none());

    let _ = std::fs::remove_dir_all(&dir);
}

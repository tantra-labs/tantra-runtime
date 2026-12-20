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
use tantra_runtime_engine::jobs::SqlxJobRegistry;
use tantra_runtime_engine::jobs::{
    BudgetUsage, CapScope, CronSchedule, FencingError, JobBudgets, JobRegistry, JobSpec, JobStatus,
    JobWorker, PendingCap, RegistryError, WorkerOutcome,
};
use tantra_runtime_persistence::{Database, migrate};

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
            Ok::<u64, String>(lease.fencing_token)
        }),
        worker_b.run_claimed(&job_id, t0(), move |lease| async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            runs_b.fetch_add(1, Ordering::SeqCst);
            Ok::<u64, String>(lease.fencing_token)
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

    // Approve -> Active -> claim -> expire -> sweep counts an attempt, stays Active.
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
    assert_eq!(job.status, JobStatus::Active);
    assert_eq!(job.consecutive_failures, 1);
    assert!(job.last_error.as_deref().unwrap().contains("lease expired"));
    assert!(job.active_lease.is_none());

    let _ = std::fs::remove_dir_all(&dir);
}

fn cron() -> CronSchedule {
    CronSchedule::new("0 10 * * 1-5").unwrap()
}

#[tokio::test]
async fn long_running_op_beyond_ttl_keeps_lease_and_is_not_double_run() {
    let (reg_a, reg_b, _url, dir) = shared_sqlite_pair().await;
    let job_id = reg_a
        .add_job(JobSpec::new("long_op", cron()))
        .await
        .unwrap();
    let worker_a = JobWorker::new(Arc::new(reg_a), "worker-a", Duration::from_secs(2));
    let worker_b = JobWorker::new(Arc::new(reg_b), "worker-b", Duration::from_secs(2));
    let runs = Arc::new(AtomicUsize::new(0));

    let runs_a = Arc::clone(&runs);
    let a = tokio::spawn(async move {
        worker_a
            .run_claimed(&job_id, t0(), move |_| async move {
                runs_a.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(3200)).await;
                Ok::<(), String>(())
            })
            .await
    });

    // After the original 2s TTL has elapsed (simulated clock), the renewed lease still blocks B.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let runs_b = Arc::clone(&runs);
    let b = worker_b
        .run_claimed(
            &job_id,
            t0() + chrono::Duration::milliseconds(2500),
            move |_| async move {
                runs_b.fetch_add(1, Ordering::SeqCst);
                Ok::<(), String>(())
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b, WorkerOutcome::AlreadyClaimed);

    let a = a.await.unwrap().unwrap().unwrap();
    assert!(matches!(a, WorkerOutcome::Executed { .. }));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

struct DropFlag(Arc<AtomicUsize>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn lost_lease_cancels_op_and_reports_lease_lost() {
    let (reg_a, reg_b, _url, dir) = shared_sqlite_pair().await;
    let job_id = reg_a.add_job(JobSpec::new("steal", cron())).await.unwrap();
    let worker_a = JobWorker::new(Arc::new(reg_a), "worker-a", Duration::from_secs(1));
    let dropped = Arc::new(AtomicUsize::new(0));

    let guard = Arc::clone(&dropped);
    let a = tokio::spawn(async move {
        worker_a
            .run_claimed(&job_id, t0(), move |_| async move {
                let _flag = DropFlag(guard);
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok::<(), String>(())
            })
            .await
    });

    // Another worker takes over (its clock says A's lease expired).
    tokio::time::sleep(Duration::from_millis(100)).await;
    reg_b
        .claim_job(
            &job_id,
            "worker-b",
            Duration::from_secs(60),
            t0() + chrono::Duration::seconds(100),
        )
        .await
        .unwrap();

    let res = a.await.unwrap();
    assert!(
        matches!(res, Err(RegistryError::LeaseLost { .. })),
        "{res:?}"
    );
    assert_eq!(
        dropped.load(Ordering::SeqCst),
        1,
        "op future must be cancelled"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn stale_token_cannot_release_or_fail_a_reclaimed_job() {
    let (reg, _b, _url, dir) = shared_sqlite_pair().await;
    let job_id = reg.add_job(JobSpec::new("stale", cron())).await.unwrap();
    let l1 = reg
        .claim_job(&job_id, "w1", Duration::from_secs(5), t0())
        .await
        .unwrap();
    let later = t0() + chrono::Duration::seconds(10);
    let l2 = reg
        .claim_job(&job_id, "w1", Duration::from_secs(60), later)
        .await
        .unwrap();
    assert!(l2.fencing_token > l1.fencing_token);

    let r = reg
        .release_lease(&job_id, "w1", l1.fencing_token, JobStatus::Completed, later)
        .await;
    assert!(
        matches!(
            r,
            Err(RegistryError::Lease(FencingError::TokenMismatch { .. }))
        ),
        "{r:?}"
    );
    let r = reg
        .release_lease_failed(&job_id, "w1", l1.fencing_token, "boom", later)
        .await;
    assert!(
        matches!(
            r,
            Err(RegistryError::Lease(FencingError::TokenMismatch { .. }))
        ),
        "{r:?}"
    );

    let job = reg.get_job(&job_id).await.unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Active);
    assert_eq!(job.consecutive_failures, 0);
    assert_eq!(job.active_lease.unwrap().fencing_token, l2.fencing_token);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn transient_op_error_keeps_job_active_until_max_consecutive_failures() {
    let (reg, _b, _url, dir) = shared_sqlite_pair().await;
    let spec = JobSpec::new("flaky", cron()).with_max_consecutive_failures(2);
    let job_id = reg.add_job(spec).await.unwrap();
    let reg = Arc::new(reg);
    let worker = JobWorker::new(reg.clone(), "w", Duration::from_secs(30));

    let out = worker
        .run_claimed(&job_id, t0(), |_| async {
            Err::<(), String>("upstream 503".into())
        })
        .await
        .unwrap();
    assert_eq!(out.unwrap_err(), "upstream 503");
    let job = reg.get_job(&job_id).await.unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Active);
    assert_eq!(job.consecutive_failures, 1);
    assert_eq!(job.last_error.as_deref(), Some("upstream 503"));
    assert!(job.active_lease.is_none());

    // A success resets the streak.
    worker
        .run_claimed(&job_id, t0(), |_| async { Ok::<(), String>(()) })
        .await
        .unwrap()
        .unwrap();
    let job = reg.get_job(&job_id).await.unwrap().unwrap();
    assert_eq!((job.consecutive_failures, job.last_error), (0, None));

    for _ in 0..2 {
        let _ = worker
            .run_claimed(&job_id, t0(), |_| async {
                Err::<(), String>("down".into())
            })
            .await
            .unwrap();
    }
    let job = reg.get_job(&job_id).await.unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Failed);
    assert_eq!(job.consecutive_failures, 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn record_usage_does_not_overwrite_concurrent_pause() {
    let (reg_a, reg_b, _url, dir) = shared_sqlite_pair().await;
    for i in 0..15 {
        let id = reg_a
            .add_job(JobSpec::new(format!("race_{i}"), cron()))
            .await
            .unwrap();
        let mut usage = BudgetUsage::new();
        usage.record_inr_cost(dec!(1), t0());
        let (p, u) = tokio::join!(reg_a.pause_job(&id), reg_b.record_usage(&id, &usage, t0()));
        p.unwrap();
        u.unwrap();
        let job = reg_a.get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Paused, "pause lost in race {i}");
        assert_eq!(job.usage.accrued_inr, dec!(1));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

fn intent_spec(name: &str, session: &str) -> JobSpec {
    let mut spec = JobSpec::new(name, cron())
        .with_metadata("kind", "trade-intent")
        .with_metadata("session_id", session);
    spec.status = JobStatus::PendingApproval;
    spec
}

#[tokio::test]
async fn concurrent_capped_adds_never_exceed_total_or_session_caps() {
    let (reg_a, reg_b, _url, dir) = shared_sqlite_pair().await;
    let reg_a = Arc::new(reg_a);
    let reg_b = Arc::new(reg_b);
    let cap = PendingCap {
        kind: "trade-intent".into(),
        max_total: 6,
        max_per_session: 3,
    };

    // 24 racing adds from 4 sessions across two connections: per-session cap 3 is
    // hit first for each session, then the total cap of 6 stops the rest.
    let mut tasks = Vec::new();
    for i in 0..24 {
        let reg = if i % 2 == 0 {
            reg_a.clone()
        } else {
            reg_b.clone()
        };
        let cap = cap.clone();
        tasks.push(tokio::spawn(async move {
            reg.add_job_capped(
                intent_spec(&format!("intent-{i}"), &format!("s{}", i % 4)),
                &cap,
            )
            .await
        }));
    }
    let mut ok = 0;
    for t in tasks {
        match t.await.unwrap() {
            Ok(_) => ok += 1,
            Err(RegistryError::CapExceeded { .. }) => {}
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    assert_eq!(ok, 6);
    let pending = reg_a.approvals_queue().await.unwrap();
    assert_eq!(pending.len(), 6);
    for s in 0..4 {
        let n = pending
            .iter()
            .filter(|j| j.metadata.get("session_id") == Some(&format!("s{s}")))
            .count();
        assert!(n <= 3, "session s{s} has {n}");
    }

    // Total cap reported as Total once full.
    let err = reg_a
        .add_job_capped(intent_spec("one-more", "fresh"), &cap)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        RegistryError::CapExceeded {
            scope: CapScope::Total,
            limit: 6
        }
    ));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn capped_add_reports_session_scope_and_ignores_other_kinds() {
    let (reg, _b, _url, dir) = shared_sqlite_pair().await;
    let cap = PendingCap {
        kind: "trade-intent".into(),
        max_total: 10,
        max_per_session: 1,
    };
    reg.add_job_capped(intent_spec("a", "s1"), &cap)
        .await
        .unwrap();
    let err = reg
        .add_job_capped(intent_spec("b", "s1"), &cap)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        RegistryError::CapExceeded {
            scope: CapScope::Session,
            limit: 1
        }
    ));
    reg.add_job_capped(intent_spec("c", "s2"), &cap)
        .await
        .unwrap();
    // Duplicate name stays a typed error, not a cap error.
    let dup = reg
        .add_job_capped(intent_spec("c", "s3"), &cap)
        .await
        .unwrap_err();
    assert!(matches!(dup, RegistryError::JobAlreadyExists(_)));
    let _ = std::fs::remove_dir_all(&dir);
}

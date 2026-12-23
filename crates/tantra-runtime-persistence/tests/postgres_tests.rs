//! Migration lifecycle on a real PostgreSQL server (skipped unless `TANTRA_TEST_DATABASE_URL` is set).

mod support;

use tantra_runtime_persistence::{migrate, migrations::rollback_last};

#[tokio::test]
async fn all_migrations_apply_roll_back_and_reapply() {
    if support::postgres_url().is_none() {
        eprintln!("skipped: TANTRA_TEST_DATABASE_URL not set");
        return;
    }
    let db = support::test_db().await;
    let all: Vec<i64> = (1..=24).collect();
    assert_eq!(migrate(&db).await.expect("first migrate"), all);
    assert_eq!(
        migrate(&db).await.expect("second migrate"),
        Vec::<i64>::new()
    );

    for v in (1..=24).rev() {
        assert_eq!(rollback_last(&db).await.expect("rollback"), Some(v));
    }
    assert_eq!(rollback_last(&db).await.expect("rollback empty"), None);
    assert_eq!(migrate(&db).await.expect("re-migrate"), all);
}

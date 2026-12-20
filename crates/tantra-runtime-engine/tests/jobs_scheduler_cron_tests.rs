//! Scheduling tests: `CronSchedule` IST default, explicit timezone evaluation,
//! and full 5-field Vixie grammar (PLAN-0001 Stage 4; runtime gap 0032).

use chrono::{DateTime, Utc};
use tantra_runtime_engine::jobs::{CronSchedule, DEFAULT_CRON_TZ, Tz};

fn ts(text: &str) -> DateTime<Utc> {
    chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S")
        .unwrap()
        .and_utc()
}

// ---------------------------------------------------------------------------
// Gap 0032 — IST default & explicit timezone golden vectors
// ---------------------------------------------------------------------------

#[test]
fn default_cron_timezone_is_ist() {
    assert_eq!(DEFAULT_CRON_TZ, Tz::Asia__Kolkata);
}

#[test]
fn ist_golden_market_open_cron_fires_at_04_00_utc() {
    // 09:30 IST Monday-Friday == 04:00 UTC Monday-Friday.
    let schedule = CronSchedule::new("30 9 * * 1-5").unwrap();
    // Monday 2025-01-06 03:59:30 UTC == 09:29:30 IST -> fires 30s later at 04:00 UTC.
    let after = ts("2025-01-06 03:59:30");
    assert_eq!(
        schedule.next_execution(after).unwrap(),
        ts("2025-01-06 04:00:00")
    );
    assert_eq!(
        schedule
            .next_execution_in(after, Tz::Asia__Kolkata)
            .unwrap(),
        ts("2025-01-06 04:00:00")
    );
    // Friday 2025-01-10 04:00:00 UTC (09:30 IST) -> skips weekend to Monday 04:00 UTC.
    assert_eq!(
        schedule.next_execution(ts("2025-01-10 04:00:00")).unwrap(),
        ts("2025-01-13 04:00:00")
    );
}

#[test]
fn ist_golden_midnight_and_pre_open_rollover() {
    // 00:00 IST == 18:30 UTC of the previous UTC calendar date.
    let midnight_ist = CronSchedule::new("0 0 * * *").unwrap();
    assert_eq!(
        midnight_ist
            .next_execution(ts("2025-01-06 18:29:00"))
            .unwrap(),
        ts("2025-01-06 18:30:00")
    );

    // 08:45 IST weekdays (pre-open price-band ingest) == 03:15 UTC weekdays.
    let pre_open = CronSchedule::new("45 8 * * 1-5").unwrap();
    assert_eq!(
        pre_open.next_execution(ts("2025-01-06 03:00:00")).unwrap(),
        ts("2025-01-06 03:15:00")
    );
}

#[test]
fn explicit_new_york_timezone_respects_est_and_edt() {
    // 09:30 America/New_York: 14:30 UTC in EST (winter), 13:30 UTC in EDT (summer).
    let us_open = CronSchedule::new("30 9 * * 1-5").unwrap();
    assert_eq!(
        us_open
            .next_execution_in(ts("2025-01-06 14:00:00"), Tz::America__New_York)
            .unwrap(),
        ts("2025-01-06 14:30:00")
    );
    assert_eq!(
        us_open
            .next_execution_in(ts("2025-07-07 13:00:00"), Tz::America__New_York)
            .unwrap(),
        ts("2025-07-07 13:30:00")
    );
}

// ---------------------------------------------------------------------------
// Explicit UTC Vixie grammar tests
// ---------------------------------------------------------------------------

#[test]
fn test_next_execution_simple_daily_expression_utc() {
    let schedule = CronSchedule::new("0 9 * * 1-5").unwrap();
    // 2025-01-06 is a Monday; the following 08:59:30 instant schedules next 09:00:00 same day.
    let after = ts("2025-01-06 08:59:30");
    let next = schedule.next_execution_utc(after).unwrap();
    assert_eq!(next, ts("2025-01-06 09:00:00"));
    // Iteration is monotonic: the next-next firing skips the weekend.
    let following = schedule.next_execution_utc(next).unwrap();
    assert_eq!(following, ts("2025-01-07 09:00:00"));
}

#[test]
fn test_next_execution_skips_weekend_utc() {
    let schedule = CronSchedule::new("0 9 * * 1-5").unwrap();
    // 2025-01-10 (Friday) 09:00 -> next firing is Monday 2025-01-13.
    let after = ts("2025-01-10 09:00:00");
    let next = schedule.next_execution_utc(after).unwrap();
    assert_eq!(next, ts("2025-01-13 09:00:00"));
}

#[test]
fn test_next_execution_every_n_minutes_utc() {
    let schedule = CronSchedule::new("*/15 * * * *").unwrap();
    let after = ts("2025-01-06 08:07:03");
    // :00, :15, :30, :45 -> 08:15.
    assert_eq!(
        schedule.next_execution_utc(after).unwrap(),
        ts("2025-01-06 08:15:00")
    );
}

#[test]
fn test_next_execution_list_fields_utc() {
    let schedule = CronSchedule::new("0 8,12,18 * * 1-5").unwrap();
    let after = ts("2025-01-06 12:00:01");
    assert_eq!(
        schedule.next_execution_utc(after).unwrap(),
        ts("2025-01-06 18:00:00")
    );
}

#[test]
fn test_next_execution_range_step_utc() {
    let schedule = CronSchedule::new("0 0 1-7/2 * *").unwrap();
    // Any 1..=7 odd day of the month at midnight.
    let after = ts("2025-01-06 00:00:01");
    assert_eq!(
        schedule.next_execution_utc(after).unwrap(),
        ts("2025-01-07 00:00:00")
    );
}

#[test]
fn test_next_execution_dom_dow_or_semantics_utc() {
    // Both day fields restricted: Vixie cron fires when EITHER matches.
    let schedule = CronSchedule::new("0 0 1 * 1").unwrap();
    // 2025-01-06 is Monday AND not the 1st; Monday matches -> fires.
    let after = ts("2025-01-05 12:00:00");
    assert_eq!(
        schedule.next_execution_utc(after).unwrap(),
        ts("2025-01-06 00:00:00")
    );
}

#[test]
fn test_next_execution_question_mark_utc() {
    let schedule = CronSchedule::new("0 9 ? * 1-5").unwrap();
    assert_eq!(
        schedule
            .next_execution_utc(ts("2025-01-06 08:59:30"))
            .unwrap(),
        ts("2025-01-06 09:00:00")
    );
}

#[test]
fn test_next_execution_vixie_dow_numbering_utc() {
    // Vixie numbering: 0 = Sunday, 6 = Saturday, 7 = Sunday.
    let sunday = CronSchedule::new("0 9 * * 0").unwrap();
    assert_eq!(
        sunday
            .next_execution_utc(ts("2025-01-05 09:00:00"))
            .unwrap(), // Sunday 09:00
        ts("2025-01-12 09:00:00")
    );
    let saturday = CronSchedule::new("0 9 * * 6").unwrap();
    assert_eq!(
        saturday
            .next_execution_utc(ts("2025-01-05 09:00:00"))
            .unwrap(),
        ts("2025-01-11 09:00:00") // Saturday 2025-01-11
    );
    let seven_is_sunday = CronSchedule::new("0 9 * * 7").unwrap();
    assert_eq!(
        seven_is_sunday
            .next_execution_utc(ts("2025-01-05 09:00:00"))
            .unwrap(),
        ts("2025-01-12 09:00:00")
    );
    let every_other_day = CronSchedule::new("0 9 * * 0-6/2").unwrap();
    // Fires Sun, Tue, Thu, Sat.
    assert_eq!(
        every_other_day
            .next_execution_utc(ts("2025-01-05 09:00:00"))
            .unwrap(),
        ts("2025-01-07 09:00:00") // Tuesday
    );
}

#[test]
fn test_next_execution_strictly_after_reference_utc() {
    let schedule = CronSchedule::new("0 * * * *").unwrap();
    let at = ts("2025-01-06 09:00:00");
    // Next hourly firing after exactly 09:00 is 10:00, never 09:00 itself.
    assert_eq!(
        schedule.next_execution_utc(at).unwrap(),
        ts("2025-01-06 10:00:00")
    );
}

#[test]
fn test_next_execution_never_firing_expression() {
    // February 31st never exists: the iterator terminates.
    let schedule = CronSchedule::new("0 0 31 2 *").unwrap();
    assert!(schedule.next_execution(ts("2025-01-06 09:00:00")).is_none());
    assert!(
        schedule
            .next_execution_utc(ts("2025-01-06 09:00:00"))
            .is_none()
    );
}

#[test]
fn test_validation_rejects_letters_and_junk() {
    // Letters / arbitrary tokens cannot be evaluated and must not register.
    assert!(CronSchedule::new("0 8 * * L").is_err());
    assert!(CronSchedule::new("abc * * * *").is_err());
    assert!(CronSchedule::new("@daily").is_err());
}

#[test]
fn test_validation_accepts_standard_grammar() {
    assert!(CronSchedule::new("* * * * *").is_ok());
    assert!(CronSchedule::new("0 8 * * 1-5").is_ok());
    assert!(CronSchedule::new("0 8,12,18 * * 1-5").is_ok());
    assert!(CronSchedule::new("*/5 * * * *").is_ok());
    assert!(CronSchedule::new("0 0 1-7/2 * *").is_ok());
    assert!(CronSchedule::new("30 7 ? * Mon-Fri").is_err()); // weekday names unsupported
}

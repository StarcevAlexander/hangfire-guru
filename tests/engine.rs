use hangfire_guru::{
    CronDateTime, CronSchedule, HangfireServer, JobState, cron_datetime_from_unix, to_unix,
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[test]
fn enqueue_runs_handler_on_due() {
    let mut server = HangfireServer::new();
    let inbox = Arc::new(Mutex::new(Vec::<Value>::new()));
    let inbox_for_handler = Arc::clone(&inbox);
    server.register("email", move |payload| {
        inbox_for_handler.lock().unwrap().push(payload.clone());
        Ok(())
    });
    let id = server.enqueue("email", json!({"to": "a@x.io"}), 100);
    server.run_due(100);
    assert_eq!(inbox.lock().unwrap().as_slice(), [json!({"to": "a@x.io"})]);
    assert_eq!(server.job(id).unwrap().state, JobState::Succeeded);
}

#[test]
fn schedule_waits_until_due() {
    let mut server = HangfireServer::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_handler = Arc::clone(&calls);
    server.register("remind", move |_payload| {
        calls_handler.fetch_add(1, Ordering::SeqCst);
        Ok(())
    });
    server.schedule("remind", json!("later"), 100, 50);
    server.run_due(120);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    server.run_due(150);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn failures_retry_with_backoff_then_succeed() {
    let mut server = HangfireServer::new();
    server.retry_policy.max_attempts = 3;
    server.retry_policy.backoff_seconds = &[10, 20, 40];
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_handler = Arc::clone(&attempts);
    server.register("flaky", move |_payload| {
        let n = attempts_handler.fetch_add(1, Ordering::SeqCst) + 1;
        if n < 3 {
            Err("boom".to_string())
        } else {
            Ok(())
        }
    });
    let id = server.enqueue("flaky", json!(null), 0);

    server.run_due(0);
    let job = server.job(id).unwrap().clone();
    assert_eq!(job.state, JobState::Scheduled);
    assert_eq!(job.attempt, 1);
    assert_eq!(job.due_at, 10);

    server.run_due(10);
    let job = server.job(id).unwrap().clone();
    assert_eq!(job.state, JobState::Scheduled);
    assert_eq!(job.due_at, 20);

    server.run_due(20);
    let job = server.job(id).unwrap().clone();
    assert_eq!(job.state, JobState::Succeeded);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[test]
fn permanent_failure_exhausts_attempts() {
    let mut server = HangfireServer::new();
    server.retry_policy.max_attempts = 2;
    server.retry_policy.backoff_seconds = &[5];
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_handler = Arc::clone(&calls);
    server.register("dead", move |_payload| {
        calls_handler.fetch_add(1, Ordering::SeqCst);
        Err("always".to_string())
    });
    let id = server.enqueue("dead", json!(null), 0);
    server.run_due(0);
    server.run_due(5);
    server.run_due(1000);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(server.job(id).unwrap().state, JobState::Failed);
    assert_eq!(server.dashboard().failed, 1);
}

#[test]
fn recurring_fires_per_cron_and_reschedules() {
    let mut server = HangfireServer::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_handler = Arc::clone(&calls);
    server.register("tick", move |_payload| {
        calls_handler.fetch_add(1, Ordering::SeqCst);
        Ok(())
    });
    let midnight = cron_datetime_from_unix(1_700_000_000);
    server
        .add_or_update_recurring("heartbeat", "*/5 * * * *", "tick", json!(null), &midnight)
        .unwrap();
    server.run_due(to_unix(&midnight) + 120);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let entry = server.recurring_jobs()[0].clone();
    let next = to_unix(&entry.next_fire.unwrap());
    server.run_due(next);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let entry = server.recurring_jobs()[0].clone();
    assert_eq!(to_unix(&entry.next_fire.unwrap()), next + 300);
}

#[test]
fn cron_parse_and_next_fire_math() {
    let daily = CronSchedule::parse("0 3 * * *").unwrap();
    let after = CronDateTime::new(2026, 12, 1, 4, 30, 0);
    let next = daily.next_fire_after(&after).unwrap();
    assert_eq!(next, CronDateTime::new(2026, 12, 2, 3, 0, 0));

    let every_five = CronSchedule::parse("*/5 * * * *").unwrap();
    let after = CronDateTime::new(2026, 12, 1, 0, 2, 0);
    let next = every_five.next_fire_after(&after).unwrap();
    assert_eq!(next, CronDateTime::new(2026, 12, 1, 0, 5, 0));

    let dow = CronSchedule::parse("0 0 * * 1").unwrap();
    let after = CronDateTime::new(2026, 12, 1, 1, 0, 0);
    let next = dow.next_fire_after(&after).unwrap();
    assert_eq!(next.day_of_week(), 1);

    assert!(CronSchedule::parse("61 * * * *").is_err());
    assert!(CronSchedule::parse("* * * *").is_err());
}

#[test]
fn delete_and_requeue_control_lifecycle() {
    let mut server = HangfireServer::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_handler = Arc::clone(&calls);
    server.register("work", move |_payload| {
        calls_handler.fetch_add(1, Ordering::SeqCst);
        Ok(())
    });
    let id = server.enqueue("work", json!(null), 0);
    assert!(server.delete(id));
    server.run_due(0);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(server.job(id).unwrap().state, JobState::Deleted);

    assert!(server.requeue(id, 10));
    server.run_due(10);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(server.job(id).unwrap().state, JobState::Succeeded);
    assert!(!server.requeue(id, 20));
}

#[test]
fn dashboard_counts_and_missing_handler_fails() {
    let mut server = HangfireServer::new();
    server.enqueue("unknown", json!(null), 0);
    server.enqueue("unknown", json!(null), 0);
    server.schedule("unknown", json!(null), 0, 100);
    server.run_due(0);
    let stats = server.dashboard();
    assert_eq!(stats.failed, 2);
    assert_eq!(stats.scheduled, 1);
    assert_eq!(stats.enqueued, 0);
    assert_eq!(stats.processing, 0);
    assert_eq!(stats.deleted, 0);
    assert_eq!(stats.recurring_jobs, 0);
}

#[test]
fn job_ids_are_monotonic() {
    let mut server = HangfireServer::new();
    let a = server.enqueue("x", json!(null), 0);
    let b = server.enqueue("x", json!(null), 0);
    let c = server.schedule("x", json!(null), 0, 10);
    assert_eq!((a, b, c), (1, 2, 3));
}

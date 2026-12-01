# hangfire-guru

**Hangfire-style background job engine for Rust** — enqueue/schedule jobs, recurring jobs on five-field cron schedules, automatic retries with backoff, explicit job states, delete/requeue lifecycle and dashboard statistics over an in-memory storage. One dependency (`serde_json`).

## Install

```toml
[dependencies]
hangfire-guru = "0.1"
```

## Usage

```rust
use hangfire_guru::HangfireServer;
use serde_json::json;

let mut server = HangfireServer::new();
server.register("email", |payload| {
    // send the email; Err triggers the retry policy
    Ok(())
});

let id = server.enqueue("email", json!({"to": "a@x.io"}), now);
server.run_due(now); // executes due jobs synchronously
```

## Scheduling and recurring

```rust
server.schedule("remind", json!("later"), now, 50); // due at now+50s
server.add_or_update_recurring("nightly", "0 3 * * *", "cleanup", json!(null), &now_utc)?;
```

Cron supports the classic five fields: `*`, lists, ranges (`10-20`), steps (`*/5`, `10-40/5`), `7` as Sunday in day-of-week, and the Dapper-of-cron DOM/DOW OR rule when both fields are restricted. `next_fire_after` walks minute-by-minute up to a year.

## Retries

The default policy is Hangfire's: 10 attempts with growing delays (`30s..30m`); customize `max_attempts` and `backoff_seconds`. A handler missing from the registry fails the job immediately — retries cannot fix a typo.

## Lifecycle and dashboard

`delete(id)` marks pending jobs `Deleted`; `requeue(id, now)` brings them back. `dashboard()` counts jobs per state (Enqueued/Scheduled/Processing/Succeeded/Failed/Deleted) plus recurring jobs.

## What is verified

Integration tests cover enqueue delivery, delayed execution, retry/backoff arithmetic through success and exhaustion, recurring firing and rescheduling on `*/5 * * * *`, cron parsing and next-fire math (daily, step, weekday, invalid specs), delete/requeue, dashboard counts and monotonic job ids.

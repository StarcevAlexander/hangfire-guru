#![deny(missing_docs)]

//! Hangfire-style background job processing: enqueued and scheduled
//! jobs, cron-driven recurring jobs, retries with stepped backoff and a
//! dashboard summary. Zero dependencies.

/// A five-field cron parser and matcher.
pub mod cron;
/// Job records, states and retry policy.
pub mod job;
/// The job server, recurring registry and dashboard.
pub mod server;

pub use cron::{CronField, CronSchedule, DateTime as CronDateTime};
pub use job::{JobRecord, JobState, RetryPolicy};
pub use server::{Dashboard, HangfireServer, RecurringEntry, cron_datetime_from_unix, to_unix};

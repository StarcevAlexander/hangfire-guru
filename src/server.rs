use crate::cron::{CronSchedule, DateTime as CronDateTime};
use crate::job::{JobRecord, JobState, RetryPolicy};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

/// A job implementation: payload in, error string on failure.
pub type JobHandler = Arc<dyn Fn(&Value) -> Result<(), String> + Send + Sync>;

/// A cron-driven recurring job definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecurringEntry {
    /// The unique recurring key.
    pub key: String,
    /// The cron expression.
    pub cron: String,
    /// The handler name.
    pub name: String,
    /// The JSON argument.
    pub payload: Value,
    /// The computed next fire time, if resolvable.
    pub next_fire: Option<CronDateTime>,
}

/// The storage and runner for jobs, handlers and recurring entries.
pub struct HangfireServer {
    jobs: BTreeMap<u64, JobRecord>,
    handlers: BTreeMap<String, JobHandler>,
    recurring: BTreeMap<String, RecurringEntry>,
    next_id: u64,
    /// The retry ladder applied to failing jobs.
    pub retry_policy: RetryPolicy,
}

/// Per-state job counts for the dashboard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dashboard {
    /// Jobs waiting for a worker.
    pub enqueued: usize,
    /// Jobs waiting for their due time.
    pub scheduled: usize,
    /// Jobs currently executing.
    pub processing: usize,
    /// Finished successfully.
    pub succeeded: usize,
    /// Exhausted retries.
    pub failed: usize,
    /// Deleted jobs.
    pub deleted: usize,
    /// Registered recurring definitions.
    pub recurring_jobs: usize,
}

impl HangfireServer {
    /// An empty server with the default retry policy.
    pub fn new() -> Self {
        HangfireServer {
            jobs: BTreeMap::new(),
            handlers: BTreeMap::new(),
            recurring: BTreeMap::new(),
            next_id: 0,
            retry_policy: RetryPolicy::default(),
        }
    }

    /// Registers the handler for a job name.
    pub fn register(
        &mut self,
        name: &str,
        handler: impl Fn(&Value) -> Result<(), String> + Send + Sync + 'static,
    ) {
        self.handlers.insert(name.to_string(), Arc::new(handler));
    }

    /// Creates a job that runs as soon as a worker picks it up.
    pub fn enqueue(&mut self, name: &str, payload: Value, now: u64) -> u64 {
        self.next_id += 1;
        let id = self.next_id;
        self.jobs.insert(
            id,
            JobRecord {
                id,
                name: name.to_string(),
                payload,
                state: JobState::Enqueued,
                created_at: now,
                due_at: now,
                attempt: 0,
                recurring_key: None,
            },
        );
        id
    }

    /// Creates a job that runs after the delay.
    pub fn schedule(&mut self, name: &str, payload: Value, now: u64, delay_seconds: u64) -> u64 {
        self.next_id += 1;
        let id = self.next_id;
        self.jobs.insert(
            id,
            JobRecord {
                id,
                name: name.to_string(),
                payload,
                state: JobState::Scheduled,
                created_at: now,
                due_at: now + delay_seconds,
                attempt: 0,
                recurring_key: None,
            },
        );
        id
    }

    /// Creates or replaces a recurring definition and recomputes its next fire.
    pub fn add_or_update_recurring(
        &mut self,
        key: &str,
        cron: &str,
        name: &str,
        payload: Value,
        now: &CronDateTime,
    ) -> Result<(), String> {
        let schedule = CronSchedule::parse(cron)?;
        let next_fire = schedule.next_fire_after(now);
        self.recurring.insert(
            key.to_string(),
            RecurringEntry {
                key: key.to_string(),
                cron: cron.to_string(),
                name: name.to_string(),
                payload,
                next_fire,
            },
        );
        Ok(())
    }

    /// Removes the recurring definition; false if absent.
    pub fn remove_recurring_if_exists(&mut self, key: &str) -> bool {
        self.recurring.remove(key).is_some()
    }

    /// All recurring definitions sorted by key.
    pub fn recurring_jobs(&self) -> Vec<&RecurringEntry> {
        self.recurring.values().collect()
    }

    /// Marks the job Deleted; false if absent.
    pub fn delete(&mut self, id: u64) -> bool {
        if let Some(job) = self.jobs.get_mut(&id) {
            if matches!(
                job.state,
                JobState::Succeeded | JobState::Failed | JobState::Deleted
            ) {
                return false;
            }
            job.state = JobState::Deleted;
            return true;
        }
        false
    }

    /// Returns a finished job to the queue; false if absent.
    pub fn requeue(&mut self, id: u64, now: u64) -> bool {
        if let Some(job) = self.jobs.get_mut(&id) {
            if job.state != JobState::Deleted {
                return false;
            }
            job.state = JobState::Enqueued;
            job.due_at = now;
            return true;
        }
        false
    }

    /// Runs every due job once, applying retries; returns processed ids.
    pub fn run_due(&mut self, now: u64) -> Vec<u64> {
        self.recurring_fire(now);
        let mut processed = Vec::new();
        let due_ids: Vec<u64> = self
            .jobs
            .values()
            .filter(|job| {
                matches!(job.state, JobState::Enqueued | JobState::Scheduled) && job.due_at <= now
            })
            .map(|job| job.id)
            .collect();
        for id in due_ids {
            if self.execute_job(id) {
                processed.push(id);
            }
        }
        processed
    }

    fn recurring_fire(&mut self, now: u64) {
        let now_cron = cron_datetime_from_unix(now);
        let keys: Vec<String> = self.recurring.keys().cloned().collect();
        for key in keys {
            let fire = {
                let entry = &self.recurring[&key];
                match entry.next_fire {
                    Some(next) if to_unix(&next) <= now => Some(next),
                    _ => None,
                }
            };
            if let Some(fire_at) = fire {
                let (name, payload, cron) = {
                    let entry = &self.recurring[&key];
                    (
                        entry.name.clone(),
                        entry.payload.clone(),
                        entry.cron.clone(),
                    )
                };
                self.enqueue(name.as_str(), payload, to_unix(&fire_at));
                let entry = self.recurring.get_mut(&key).unwrap();
                entry.next_fire = CronSchedule::parse(&cron)
                    .ok()
                    .and_then(|schedule| schedule.next_fire_after(&now_cron));
            }
        }
    }

    fn execute_job(&mut self, id: u64) -> bool {
        let Some(job) = self.jobs.get_mut(&id) else {
            return false;
        };
        let name = job.name.clone();
        let payload = job.payload.clone();
        let handler = self.handlers.get(&name).cloned();
        if let Some(job) = self.jobs.get_mut(&id) {
            job.state = JobState::Processing;
        }
        let outcome = match handler {
            Some(handler) => handler(&payload),
            None => {
                if let Some(job) = self.jobs.get_mut(&id) {
                    job.state = JobState::Failed;
                }
                return false;
            }
        };
        let Some(job) = self.jobs.get_mut(&id) else {
            return false;
        };
        job.attempt += 1;
        match outcome {
            Ok(()) => {
                job.state = JobState::Succeeded;
                true
            }
            Err(reason) => {
                if job.attempt < self.retry_policy.max_attempts {
                    let delay = self.retry_policy.delay_for(job.attempt);
                    job.state = JobState::Scheduled;
                    job.due_at = job.created_at + delay;
                    false
                } else {
                    job.state = JobState::Failed;
                    let _ = reason;
                    false
                }
            }
        }
    }

    /// The job record by id.
    pub fn job(&self, id: u64) -> Option<&JobRecord> {
        self.jobs.get(&id)
    }

    /// Aggregated per-state counts.
    pub fn dashboard(&self) -> Dashboard {
        let mut counts = Dashboard {
            enqueued: 0,
            scheduled: 0,
            processing: 0,
            succeeded: 0,
            failed: 0,
            deleted: 0,
            recurring_jobs: self.recurring.len(),
        };
        for job in self.jobs.values() {
            match job.state {
                JobState::Enqueued => counts.enqueued += 1,
                JobState::Scheduled => counts.scheduled += 1,
                JobState::Processing => counts.processing += 1,
                JobState::Succeeded => counts.succeeded += 1,
                JobState::Failed => counts.failed += 1,
                JobState::Deleted => counts.deleted += 1,
            }
        }
        counts
    }
}

impl Default for HangfireServer {
    fn default() -> Self {
        Self::new()
    }
}

/// Converts a unix timestamp into the cron matcher's date-time.
/// Converts a unix timestamp into the cron matcher's date-time.
pub fn cron_datetime_from_unix(unix: u64) -> CronDateTime {
    let days = (unix / 86400) as i64;
    let seconds_of_day = unix % 86400;
    let (year, month, day) = civil_from_days_public(days);
    CronDateTime::new(
        year,
        month,
        day,
        (seconds_of_day / 3600) as u32,
        ((seconds_of_day % 3600) / 60) as u32,
        (seconds_of_day % 60) as u32,
    )
}

/// Converts the cron date-time back to a unix timestamp.
pub fn to_unix(date: &CronDateTime) -> u64 {
    let serial = days_from_civil_public(date.year, date.month, date.day);
    serial * 86400 + (date.hour as u64) * 3600 + (date.minute as u64) * 60 + date.second as u64
}

fn days_from_civil_public(year: i32, month: u32, day: u32) -> u64 {
    let shifted_year = year - if month <= 2 { 1 } else { 0 };
    let era = shifted_year.div_euclid(400);
    let year_of_era = shifted_year - era * 400;
    let day_of_year = ((153 * (month - if month > 2 { 3 } else { 9 }) + 2) / 5 + day - 1) as i64;
    let day_of_era =
        year_of_era as i64 * 365 + year_of_era as i64 / 4 - year_of_era as i64 / 100 + day_of_year;
    (era as i64 * 146097 + day_of_era - 719468) as u64
}

fn civil_from_days_public(serial: i64) -> (i32, u32, u32) {
    let z = serial + 719468;
    let era = z.div_euclid(146097);
    let day_of_era = z - era * 146097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_padded = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_padded + 2) / 5 + 1;
    let month = if month_padded < 10 {
        month_padded + 3
    } else {
        month_padded - 9
    };
    let year = if month <= 2 { year + 1 } else { year };
    (year as i32, month as u32, day as u32)
}

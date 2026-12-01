use crate::cron::{CronSchedule, DateTime as CronDateTime};
use crate::job::{JobRecord, JobState, RetryPolicy};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

pub type JobHandler = Arc<dyn Fn(&Value) -> Result<(), String> + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecurringEntry {
    pub key: String,
    pub cron: String,
    pub name: String,
    pub payload: Value,
    pub next_fire: Option<CronDateTime>,
}

pub struct HangfireServer {
    jobs: BTreeMap<u64, JobRecord>,
    handlers: BTreeMap<String, JobHandler>,
    recurring: BTreeMap<String, RecurringEntry>,
    next_id: u64,
    pub retry_policy: RetryPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dashboard {
    pub enqueued: usize,
    pub scheduled: usize,
    pub processing: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub deleted: usize,
    pub recurring_jobs: usize,
}

impl HangfireServer {
    pub fn new() -> Self {
        HangfireServer {
            jobs: BTreeMap::new(),
            handlers: BTreeMap::new(),
            recurring: BTreeMap::new(),
            next_id: 0,
            retry_policy: RetryPolicy::default(),
        }
    }

    pub fn register(
        &mut self,
        name: &str,
        handler: impl Fn(&Value) -> Result<(), String> + Send + Sync + 'static,
    ) {
        self.handlers.insert(name.to_string(), Arc::new(handler));
    }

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

    pub fn remove_recurring_if_exists(&mut self, key: &str) -> bool {
        self.recurring.remove(key).is_some()
    }

    pub fn recurring_jobs(&self) -> Vec<&RecurringEntry> {
        self.recurring.values().collect()
    }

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

    pub fn job(&self, id: u64) -> Option<&JobRecord> {
        self.jobs.get(&id)
    }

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

use serde_json::Value;

/// The lifecycle state of a background job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    /// Waiting for a worker.
    Enqueued,
    /// Waiting for its due time.
    Scheduled,
    /// Currently executing.
    Processing,
    /// Finished successfully.
    Succeeded,
    /// Exhausted its attempts.
    Failed,
    /// Removed before completion.
    Deleted,
}

impl JobState {
    /// The Hangfire-style state name.
    pub fn as_str(self) -> &'static str {
        match self {
            JobState::Enqueued => "Enqueued",
            JobState::Scheduled => "Scheduled",
            JobState::Processing => "Processing",
            JobState::Succeeded => "Succeeded",
            JobState::Failed => "Failed",
            JobState::Deleted => "Deleted",
        }
    }
}

/// A stored job with its payload, state and schedule.
#[derive(Debug, Clone)]
pub struct JobRecord {
    /// The unique job id.
    pub id: u64,
    /// The registered handler name.
    pub name: String,
    /// The JSON argument.
    pub payload: Value,
    /// The current state.
    pub state: JobState,
    /// Creation unix time.
    pub created_at: u64,
    /// When the job should run.
    pub due_at: u64,
    /// Completed attempt count.
    pub attempt: u32,
    /// The recurring job key, if recurring.
    pub recurring_key: Option<String>,
}

/// Automatic retry settings with a stepped backoff ladder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Attempts before a job is marked Failed.
    pub max_attempts: u32,
    /// Delay after the n-th failed attempt.
    pub backoff_seconds: &'static [u64],
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_attempts: 10,
            backoff_seconds: &[30, 60, 120, 240, 480, 900, 1800],
        }
    }
}

impl RetryPolicy {
    /// The delay before the given attempt, clamped to the ladder end.
    pub fn delay_for(&self, attempt: u32) -> u64 {
        let index = attempt.saturating_sub(1) as usize;
        self.backoff_seconds
            .get(index)
            .copied()
            .unwrap_or_else(|| *self.backoff_seconds.last().unwrap_or(&60))
    }
}

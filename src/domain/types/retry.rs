use std::time::Duration;

#[derive(Debug, Clone)]
pub enum BackoffStrategy {
    Fixed(Duration),
    Exponential { base: Duration, max: Duration },
}

impl BackoffStrategy {
    pub fn delay_for(&self, attempt: u32) -> Duration {
        match self {
            BackoffStrategy::Fixed(d) => *d,
            BackoffStrategy::Exponential { base, max } => {
                let scaled = base.saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)));
                scaled.min(*max)
            }
        }
    }
}

/// OCP: behavior of "should we retry" is a plain function pointer supplied by
/// the workflow author — the engine's retry loop never branches on error kind.
#[derive(Clone)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub backoff: BackoffStrategy,
    pub retry_on: fn(&crate::domain::types::WorkflowError) -> bool,
}

fn default_retry_on(_: &crate::domain::types::WorkflowError) -> bool {
    true
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            backoff: BackoffStrategy::Exponential {
                base: Duration::from_millis(200),
                max: Duration::from_secs(30),
            },
            retry_on: default_retry_on,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinPolicy {
    /// Returns the first error as soon as it arrives; still-pending futures
    /// are dropped, which cancels them mid-`.await` (real cancellation).
    FailFast,
    /// Waits for every future and returns the first error if any failed.
    CollectAll,
}

#[derive(Clone)]
pub struct WorkflowConfig {
    pub timeout: Duration,
    pub retry: RetryPolicy,
    pub concurrency_limit: Option<u32>,
    pub version: u32,
}

impl Default for WorkflowConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(24 * 3600),
            retry: RetryPolicy::default(),
            concurrency_limit: None,
            version: 1,
        }
    }
}

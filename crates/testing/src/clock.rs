use async_trait::async_trait;
use domain::Clock;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;

/// LSP: a drop-in substitute for domain::RealClock — Context::sleep can't
/// tell the difference, only how long it actually waits differs.
pub struct TestClock {
    elapsed: watch::Sender<Duration>,
    total: Mutex<Duration>,
}

impl TestClock {
    pub fn new() -> Self {
        let (tx, _rx) = watch::channel(Duration::ZERO);
        Self {
            elapsed: tx,
            total: Mutex::new(Duration::ZERO),
        }
    }

    /// Fast-forwards virtual time, waking any Context::sleep() calls whose
    /// target has now been reached.
    pub fn advance_time(&self, by: Duration) {
        let mut total = self.total.lock().unwrap();
        *total += by;
        let _ = self.elapsed.send(*total);
    }
}

impl Default for TestClock {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Clock for TestClock {
    async fn sleep(&self, duration: Duration) {
        let target = *self.total.lock().unwrap() + duration;
        let mut rx = self.elapsed.subscribe();
        while *rx.borrow() < target {
            if rx.changed().await.is_err() {
                return; // sender dropped — nothing more will ever advance
            }
        }
    }
}

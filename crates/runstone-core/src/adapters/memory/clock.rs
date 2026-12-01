use crate::ports::Clock;
use async_trait::async_trait;
use std::time::Duration;

#[cfg(any(test, feature = "testing"))]
use parking_lot::Mutex;
#[cfg(any(test, feature = "testing"))]
use std::sync::Arc;

pub struct RealClock;

#[async_trait]
impl Clock for RealClock {
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

// ============================================================================
// Test-only clock for fast-forwarding time in tests
// ============================================================================

/// Test-only clock that allows fast-forwarding virtual time.
///
/// Drop-in substitute for `RealClock` that enables instant time progression
/// in tests without waiting for actual duration to elapse.
#[cfg(any(test, feature = "testing"))]
pub struct TestClock {
    elapsed: tokio::sync::watch::Sender<Duration>,
    total: Mutex<Duration>,
}

#[cfg(any(test, feature = "testing"))]
impl TestClock {
    pub fn new() -> Arc<Self> {
        let (tx, _rx) = tokio::sync::watch::channel(Duration::ZERO);
        Arc::new(Self {
            elapsed: tx,
            total: Mutex::new(Duration::ZERO),
        })
    }

    /// Fast-forwards virtual time, waking any `Context::sleep()` calls whose
    /// target has now been reached.
    pub fn advance_time(&self, by: Duration) {
        let total = {
            let mut total = self.total.lock();
            *total += by;
            *total
        };
        let _ = self.elapsed.send(total);
    }
}

#[cfg(any(test, feature = "testing"))]
#[async_trait]
impl Clock for TestClock {
    async fn sleep(&self, duration: Duration) {
        // Release the guard before awaiting: parking_lot guards are not `Send`.
        let now = *self.total.lock();
        let target = now + duration;
        let mut rx = self.elapsed.subscribe();
        while *rx.borrow() < target {
            if rx.changed().await.is_err() {
                return; // sender dropped — nothing more will ever advance
            }
        }
    }
}

//! Virtual-time test harness for downstream crates.
//!
//! Gated behind the `testing` cargo feature (always on for this crate's own
//! tests): `TestClock` fast-forwards `ctx.sleep`, and `test_client` wires a
//! full in-process engine around it. The same `Orchestrator`,
//! `MemoryStateStore`, and `Registry` used in production — only time differs.

use crate::adapters::memory::{MemoryEventBus, MemoryStateStore, TestClock};
use crate::application::orchestrator::Orchestrator;
use crate::{RunId, RunReader, StateStore, StepRecord, WorkflowError};
use std::sync::Arc;
use std::time::Duration;

/// Everything a test needs beyond the ordinary trigger/publish/run surface:
/// time control and step assertions/mocking. Backed by the same
/// MemoryStateStore used in production dev mode — the difference is
/// TestClock instead of RealClock.
pub struct TestEngine {
    store: Arc<MemoryStateStore>,
    clock: Arc<TestClock>,
}

impl TestEngine {
    pub fn advance_time(&self, by: Duration) {
        self.clock.advance_time(by);
    }

    /// Panics (test-assertion style) if `step` never recorded a result for `run_id`.
    pub async fn assert_step_ran(&self, run_id: RunId, step: &str) {
        let history = self.store.history(run_id).await.unwrap_or_default();
        assert!(
            history.iter().any(|r| r.name == step),
            "expected step '{step}' to have run for {run_id}, but it never recorded a result"
        );
    }

    /// True when no steps were ever recorded for this run.
    pub async fn store_history_is_empty(&self, run_id: RunId) -> bool {
        self.store
            .history(run_id)
            .await
            .map(|h| h.is_empty())
            .unwrap_or(true)
    }

    /// Pre-seeds a step's cached result so ctx.step(name, ...) returns this
    /// value without invoking the workflow's closure at all — the same path
    /// real replay-on-crash uses, just seeded manually ahead of time.
    pub async fn mock_step<T: serde::Serialize>(
        &self,
        run_id: RunId,
        step: &str,
        result: Result<T, String>,
    ) -> Result<(), WorkflowError> {
        let result = match result {
            Ok(v) => {
                Ok(serde_json::to_value(v).map_err(|e| WorkflowError::Internal(e.to_string()))?)
            }
            Err(e) => Err(e),
        };
        self.store
            .record_step(StepRecord {
                run_id,
                name: step.to_string(),
                attempt: 1,
                result,
                recorded_at: chrono::Utc::now(),
            })
            .await
    }
}

/// Builds a fully wired in-process engine — same Orchestrator, same
/// MemoryStateStore, but with TestClock instead of RealClock. Register
/// workflows exactly as in production.
pub fn test_client(registry: crate::Registry) -> (Arc<Orchestrator>, TestEngine) {
    let store = MemoryStateStore::new();
    let bus = MemoryEventBus::new();
    let realtime = crate::BroadcastRealtimeBus::new();
    let clock = TestClock::new();

    let orchestrator = Orchestrator::with_clock(
        registry,
        store.clone(),
        bus.clone(),
        bus,
        Arc::new(realtime),
        clock.clone(),
    );

    (orchestrator, TestEngine { store, clock })
}

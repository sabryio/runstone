mod clock;

use adapter_memory::{MemoryEventBus, MemoryStateStore};
use clock::TestClock;
use domain::{RunId, RunReader, StateStore, StepRecord, WorkflowError};
use engine::{Orchestrator, Registry};
use std::sync::Arc;
use std::time::Duration;

/// Everything a test needs beyond the ordinary trigger/publish/run surface:
/// time control and step assertions/mocking. Backed by the same
/// MemoryStateStore adapter-memory uses in production dev mode — the
/// difference is TestClock instead of RealClock.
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
            Ok(v) => Ok(serde_json::to_value(v).map_err(|e| WorkflowError::Internal(e.to_string()))?),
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
/// MemoryStateStore, but with TestClock instead of RealClock (LSP: identical
/// trait, different substitutability point). Register workflows on the
/// returned Registry-driven Orchestrator exactly as in production.
pub fn test_client(registry: Registry) -> (Arc<Orchestrator>, TestEngine) {
    let store = MemoryStateStore::new();
    let bus = MemoryEventBus::new();
    let clock = Arc::new(TestClock::new());

    let orchestrator = Orchestrator::with_clock(registry, store.clone(), bus.clone(), bus, clock.clone());

    (orchestrator, TestEngine { store, clock })
}

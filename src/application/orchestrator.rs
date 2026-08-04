use crate::application::registry::Registry;
use crate::{
    Clock, Context, EventPublisher, EventSubscriber, Paginated, RealClock, RealtimeBus, RunFilter, RunId, RunSnapshot, RunStatus, StateStore, StepRecord, WorkflowError, WorkflowInvoker,
};
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::task::AbortHandle;

/// SRP: coordinates dispatch, retry, and cancellation. It never talks to
/// Postgres, HTTP, or any concrete transport directly — everything it needs
/// arrives as a trait object (DIP), so adapter-memory today and
/// adapter-postgres later are interchangeable without this file changing.
#[derive(Clone)]
pub struct Orchestrator {
    registry: Arc<Registry>,
    store: Arc<dyn StateStore>,
    publisher: Arc<dyn EventPublisher>,
    subscriber: Arc<dyn EventSubscriber>,
    clock: Arc<dyn Clock>,
    realtime_bus: Arc<dyn RealtimeBus>,
    pub(crate) running: Arc<Mutex<HashMap<RunId, AbortHandle>>>,
    /// Active-run count per workflow name — enforces WorkflowConfig::concurrency_limit.
    active_counts: Arc<Mutex<HashMap<String, u32>>>,
    /// Workflow names currently rejecting new triggers (AdminClient::pause_workflow).
    pub(crate) paused: Arc<Mutex<std::collections::HashSet<String>>>,
    /// Engine-wide: rejects ALL new triggers once AdminClient::drain begins.
    pub(crate) draining: Arc<std::sync::atomic::AtomicBool>,
}

impl Orchestrator {
    pub fn new(
        registry: Registry,
        store: Arc<dyn StateStore>,
        publisher: Arc<dyn EventPublisher>,
        subscriber: Arc<dyn EventSubscriber>,
        realtime_bus: Arc<dyn RealtimeBus>,
    ) -> Arc<Self> {
        Self::with_clock(
            registry,
            store,
            publisher,
            subscriber,
            realtime_bus,
            Arc::new(RealClock),
        )
    }

    /// LSP: identical to `new`, but with an injected Clock — TestClock is a
    /// drop-in substitute for RealClock, orchestrator behavior is otherwise
    /// unchanged. This is what powers `engine::testing::test_client`.
    pub fn with_clock(
        registry: Registry,
        store: Arc<dyn StateStore>,
        publisher: Arc<dyn EventPublisher>,
        subscriber: Arc<dyn EventSubscriber>,
        realtime_bus: Arc<dyn RealtimeBus>,
        clock: Arc<dyn Clock>,
    ) -> Arc<Self> {
        Arc::new(Self {
            registry: Arc::new(registry),
            store,
            publisher,
            subscriber,
            clock,
            realtime_bus,
            running: Arc::new(Mutex::new(HashMap::new())),
            active_counts: Arc::new(Mutex::new(HashMap::new())),
            paused: Arc::new(Mutex::new(std::collections::HashSet::new())),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }

    pub fn registered_workflows(&self) -> Vec<String> {
        self.registry.names()
    }

    pub async fn trigger(
        &self,
        workflow: &str,
        input: serde_json::Value,
    ) -> Result<RunId, WorkflowError> {
        if self.draining.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(WorkflowError::Internal(
                "engine is draining, not accepting new runs".into(),
            ));
        }
        if self.paused.lock().unwrap().contains(workflow) {
            return Err(WorkflowError::Internal(format!(
                "workflow '{workflow}' is paused"
            )));
        }
        let def = self
            .registry
            .get(workflow)
            .ok_or_else(|| WorkflowError::UnknownWorkflow {
                name: workflow.to_string(),
            })?;
        if let Some(limit) = def.config().concurrency_limit {
            let mut counts = self.active_counts.lock().unwrap();
            let count = counts.entry(workflow.to_string()).or_insert(0);
            if *count >= limit {
                return Err(WorkflowError::ConcurrencyLimitReached {
                    workflow: workflow.to_string(),
                });
            }
            *count += 1;
        }
        let run_id = RunId::new();
        self.store
            .create_run(run_id, workflow, input.clone(), None)
            .await?;
        self.spawn_execution(run_id, def, input);
        Ok(run_id)
    }

    /// Runs `workflow` at a future time without holding the caller's connection open.
    pub async fn schedule(
        &self,
        workflow: &str,
        input: serde_json::Value,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<RunId, WorkflowError> {
        self.registry
            .get(workflow)
            .ok_or_else(|| WorkflowError::UnknownWorkflow {
                name: workflow.to_string(),
            })?;
        let run_id = RunId::new();
        self.store
            .create_run(run_id, workflow, input.clone(), None)
            .await?;

        let this = self.clone();
        let workflow = workflow.to_string();
        tokio::spawn(async move {
            let delay = (at - chrono::Utc::now()).to_std().unwrap_or_default();
            tokio::time::sleep(delay).await;
            if let Some(def) = this.registry.get(&workflow) {
                this.spawn_execution(run_id, def, input);
            }
        });
        Ok(run_id)
    }

    pub async fn metrics(&self) -> Result<crate::EngineMetrics, WorkflowError> {
        let page = self.store.list_runs(RunFilter::default()).await?;
        let mut m = crate::EngineMetrics {
            pending: 0,
            running: 0,
            completed: 0,
            failed: 0,
            cancelled: 0,
        };
        for run in page.items {
            match run.status {
                RunStatus::Pending => m.pending += 1,
                RunStatus::Running => m.running += 1,
                RunStatus::Completed { .. } => m.completed += 1,
                RunStatus::Failed { .. } => m.failed += 1,
                RunStatus::Cancelled => m.cancelled += 1,
            }
        }
        Ok(m)
    }

    pub async fn trigger_idempotent(
        &self,
        key: &str,
        workflow: &str,
        input: serde_json::Value,
    ) -> Result<RunId, WorkflowError> {
        if let Some(existing) = self.store.find_by_idempotency_key(key).await? {
            return Ok(existing);
        }
        let run_id = self.trigger(workflow, input).await?;
        self.store.put_idempotency_key(key, run_id).await?;
        Ok(run_id)
    }

    pub async fn publish(
        &self,
        name: &str,
        payload: serde_json::Value,
    ) -> Result<RunId, WorkflowError> {
        self.publish_correlated(name, None, payload).await
    }

    pub async fn publish_correlated(
        &self,
        name: &str,
        correlation_id: Option<&str>,
        payload: serde_json::Value,
    ) -> Result<RunId, WorkflowError> {
        let event_id = RunId::new();
        self.publisher
            .publish(name, correlation_id, payload.clone())
            .await?;
        for sub in self.registry.subscribers_for(name) {
            let input = (sub.map)(payload.clone());
            if let Err(e) = self
                .trigger_with_event(&sub.workflow, input, event_id)
                .await
            {
                tracing::error!(event = name, workflow = %sub.workflow, error = %e, "subscriber trigger failed");
            }
        }
        Ok(event_id)
    }

    /// Like `trigger`, but stamps the run with the event that caused it.
    async fn trigger_with_event(
        &self,
        workflow: &str,
        input: serde_json::Value,
        event_id: RunId,
    ) -> Result<RunId, WorkflowError> {
        if self.draining.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(WorkflowError::Internal(
                "engine is draining, not accepting new runs".into(),
            ));
        }
        if self.paused.lock().unwrap().contains(workflow) {
            return Err(WorkflowError::Internal(format!(
                "workflow '{workflow}' is paused"
            )));
        }
        let def = self
            .registry
            .get(workflow)
            .ok_or_else(|| WorkflowError::UnknownWorkflow {
                name: workflow.to_string(),
            })?;
        if let Some(limit) = def.config().concurrency_limit {
            let mut counts = self.active_counts.lock().unwrap();
            let count = counts.entry(workflow.to_string()).or_insert(0);
            if *count >= limit {
                return Err(WorkflowError::ConcurrencyLimitReached {
                    workflow: workflow.to_string(),
                });
            }
            *count += 1;
        }
        let run_id = RunId::new();
        self.store
            .create_run(run_id, workflow, input.clone(), Some(event_id))
            .await?;
        self.spawn_execution(run_id, def, input);
        Ok(run_id)
    }

    pub async fn get_run(&self, id: RunId) -> Result<RunSnapshot, WorkflowError> {
        self.store.get_run(id).await
    }

    pub async fn list_runs(
        &self,
        filter: RunFilter,
    ) -> Result<Paginated<RunSnapshot>, WorkflowError> {
        self.store.list_runs(filter).await
    }

    pub async fn history(&self, id: RunId) -> Result<Vec<StepRecord>, WorkflowError> {
        self.store.history(id).await
    }

    /// Persists a step result on behalf of an external worker (e.g. TypeScript).
    /// Same path Rust's Context::step uses internally — exposed here so the
    /// HTTP layer can write checkpoints sent by remote workers.
    /// Retrieves a cached step result for a given run and step name.
    /// Used by the /internal/fetch route to replay cached HTTP responses
    /// without re-executing the outbound request.
    pub async fn get_step_result(
        &self,
        run_id: RunId,
        step: &str,
    ) -> Result<Option<Result<serde_json::Value, String>>, WorkflowError> {
        self.store.get_step_result(run_id, step).await
    }

    pub async fn record_step(
        &self,
        run_id: RunId,
        name: String,
        result: Result<serde_json::Value, String>,
    ) -> Result<(), WorkflowError> {
        self.store
            .record_step(StepRecord {
                run_id,
                name,
                attempt: 1,
                result,
                recorded_at: chrono::Utc::now(),
            })
            .await
    }

    pub async fn cancel(&self, id: RunId) -> Result<(), WorkflowError> {
        if let Some(handle) = self.running.lock().unwrap().remove(&id) {
            handle.abort();
        }
        self.store.set_status(id, RunStatus::Cancelled).await
    }

    /// Re-runs from the last checkpointed step — cached steps replay instantly
    /// via Context::step, only the previously failed step (and onward) re-executes.
    pub async fn retry(&self, id: RunId) -> Result<(), WorkflowError> {
        let snapshot = self.store.get_run(id).await?;
        let def = self.registry.get(&snapshot.workflow).ok_or_else(|| {
            WorkflowError::UnknownWorkflow {
                name: snapshot.workflow.clone(),
            }
        })?;
        self.store.set_status(id, RunStatus::Running).await?;
        self.spawn_execution(id, def, snapshot.input);
        Ok(())
    }

    fn spawn_execution(
        &self,
        run_id: RunId,
        def: Arc<dyn crate::ErasedWorkflow>,
        input: serde_json::Value,
    ) {
        let store = self.store.clone();
        let publisher = self.publisher.clone();
        let subscriber = self.subscriber.clone();
        let realtime_bus = self.realtime_bus.clone();
        let this = self.clone();
        let running = self.running.clone();
        let active_counts = self.active_counts.clone();
        let clock = self.clock.clone();

        let handle = tokio::spawn(async move {
            let config = def.config();
            let ctx = Context::new(
                run_id,
                store.clone(),
                publisher,
                subscriber,
                Arc::new(this.clone()) as Arc<dyn WorkflowInvoker>,
                clock,
                realtime_bus,
            );

            let _ = store.set_status(run_id, RunStatus::Running).await;

            let mut attempt = 0u32;
            let result = loop {
                attempt += 1;
                let attempt_result = match tokio::time::timeout(
                    config.timeout,
                    def.run_erased(ctx.clone(), input.clone()),
                )
                .await
                {
                    Ok(inner) => inner,
                    Err(_) => Err(WorkflowError::timeout(def.name(), config.timeout)),
                };
                match attempt_result {
                    Ok(output) => break Ok(output),
                    Err(e @ WorkflowError::Fatal { .. }) => break Err(e),
                    Err(e)
                        if attempt >= config.retry.max_attempts || !(config.retry.retry_on)(&e) =>
                    {
                        break Err(e)
                    }
                    Err(_) => {
                        let delay = config.retry.backoff.delay_for(attempt);
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                }
            };

            match result {
                Ok(output) => {
                    let _ = store
                        .set_status(run_id, RunStatus::Completed { output })
                        .await;
                }
                Err(e) => {
                    let _ = store
                        .set_status(
                            run_id,
                            RunStatus::Failed {
                                error: e.to_string(),
                            },
                        )
                        .await;
                    // Emit system lifecycle event so user workflows subscribed
                    // to "workflow/run.failed" can react (alerting, dead-letter
                    // processors, audit trails, etc.).
                    //
                    // Recursion guard: skip the emit if the failing workflow is
                    // itself subscribed to "workflow/run.failed" — that means it
                    // IS a failure handler and re-emitting would create a loop.
                    let is_failure_handler = this
                        .registry
                        .subscribers_for("workflow/run.failed")
                        .iter()
                        .any(|s| s.workflow == def.name());
                    if !is_failure_handler {
                        if let Ok(payload) = serde_json::to_value(crate::RunFailedPayload {
                            error: crate::RunFailedError {
                                message: e.to_string(),
                                name: "WorkflowError".into(),
                            },
                            workflow_id: def.name().to_string(),
                            run_id,
                            input: input.clone(),
                        }) {
                            // Use the orchestrator (not the raw bus) so
                            // publish_correlated fans out to subscribed workflows.
                            let _ = this
                                .publish_correlated("workflow/run.failed", None, payload)
                                .await;
                        }
                    }
                }
            }
            running.lock().unwrap().remove(&run_id);
            if config.concurrency_limit.is_some() {
                if let Some(count) = active_counts.lock().unwrap().get_mut(def.name()) {
                    *count = count.saturating_sub(1);
                }
            }
        });

        self.running
            .lock()
            .unwrap()
            .insert(run_id, handle.abort_handle());
    }
}

/// Implements the domain-defined WorkflowInvoker port so Context::call /
/// Context::spawn can reach back into the orchestrator without domain
/// depending on this crate (DIP, same pattern as StateStore/EventPublisher).
#[async_trait]
impl WorkflowInvoker for Orchestrator {
    async fn call(
        &self,
        workflow: &str,
        input: serde_json::Value,
    ) -> Result<serde_json::Value, WorkflowError> {
        let def = self
            .registry
            .get(workflow)
            .ok_or_else(|| WorkflowError::UnknownWorkflow {
                name: workflow.to_string(),
            })?;
        let run_id = RunId::new();
        self.store
            .create_run(run_id, workflow, input.clone(), None)
            .await?;
        let ctx = Context::new(
            run_id,
            self.store.clone(),
            self.publisher.clone(),
            self.subscriber.clone(),
            Arc::new(self.clone()) as Arc<dyn WorkflowInvoker>,
            self.clock.clone(),
            self.realtime_bus.clone(),
        );
        let output = def.run_erased(ctx, input).await?;
        self.store
            .set_status(
                run_id,
                RunStatus::Completed {
                    output: output.clone(),
                },
            )
            .await?;
        Ok(output)
    }

    async fn spawn(
        &self,
        workflow: &str,
        input: serde_json::Value,
    ) -> Result<RunId, WorkflowError> {
        self.trigger(workflow, input).await
    }
}

// ============================================================================
// Test utilities
// ============================================================================

/// Test utilities for in-process engine testing with virtual time control.
///
/// These utilities are available in both unit tests and integration tests.
#[cfg(test)]
pub mod test {
    use super::*;
    use crate::{
        adapters::memory::{MemoryEventBus, MemoryStateStore, TestClock},
        application::Registry,
        domain::types::StepRecord,
        ports::RunReader,
    };

    /// Everything a test needs beyond the ordinary trigger/publish/run surface:
    /// time control and step assertions/mocking. Backed by the same
    /// MemoryStateStore used in production dev mode — the difference is
    /// TestClock instead of RealClock.
    pub struct TestEngine {
        store: Arc<MemoryStateStore>,
        clock: Arc<TestClock>,
    }

    impl TestEngine {
        pub fn advance_time(&self, by: std::time::Duration) {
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
            let result =
                match result {
                    Ok(v) => Ok(serde_json::to_value(v)
                        .map_err(|e| WorkflowError::Internal(e.to_string()))?),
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

    // ========================================================================
    // Tests
    // ========================================================================

    #[derive(Debug, serde::Serialize, serde::Deserialize)]
    struct SleepyInput {
        seconds: u64,
    }

    #[derive(Debug, serde::Serialize, serde::Deserialize)]
    struct SleepyOutput {
        a: i32,
        b: i32,
    }

    /// Runs step-a, sleeps for `seconds` (virtual time in tests), then runs
    /// step-b. Used to exercise both TestClock::advance_time and mock_step:
    /// step-b's real closure returns 2, so if a mocked value shows up instead,
    /// we know the mock actually intercepted execution rather than being ignored.
    struct SleepyWorkflow;

    impl crate::Workflow for SleepyWorkflow {
        const NAME: &'static str = "sleepy";
        type Input = SleepyInput;
        type Output = SleepyOutput;

        fn run(
            &self,
            ctx: crate::Context,
            input: Self::Input,
        ) -> futures::future::BoxFuture<'static, Result<Self::Output, crate::WorkflowError>>
        {
            Box::pin(async move {
                let a: i32 = ctx.step("step-a", || async { Ok(1) }).await?;
                ctx.sleep("wait", std::time::Duration::from_secs(input.seconds))
                    .await?;
                let b: i32 = ctx.step("step-b", || async { Ok(2) }).await?;
                Ok(SleepyOutput { a, b })
            })
        }
    }

    #[tokio::test]
    async fn test_clock_fast_forwards_ctx_sleep() {
        let mut registry = Registry::new();
        registry.register(SleepyWorkflow);
        let (orchestrator, test_engine) = test_client(registry);

        let start = std::time::Instant::now();
        let run_id = orchestrator
            .trigger("sleepy", serde_json::json!({ "seconds": 3600 }))
            .await
            .unwrap();

        // Give the spawned task a moment to run step-a and reach ctx.sleep —
        // step-a's closure is synchronous, so this is reliably fast in practice.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        // Without TestClock this would take a full simulated hour; advance_time
        // releases it instantly.
        test_engine.advance_time(std::time::Duration::from_secs(3600));

        let mut snapshot = orchestrator.get_run(run_id).await.unwrap();
        for _ in 0..50 {
            if matches!(snapshot.status, crate::RunStatus::Completed { .. }) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            snapshot = orchestrator.get_run(run_id).await.unwrap();
        }

        assert!(
            matches!(snapshot.status, crate::RunStatus::Completed { .. }),
            "expected run to complete, got {:?}",
            snapshot.status
        );
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "test took {:?} — TestClock did not actually fast-forward the sleep",
            start.elapsed()
        );

        test_engine.assert_step_ran(run_id, "step-a").await;
        test_engine.assert_step_ran(run_id, "step-b").await;
    }

    #[tokio::test]
    async fn test_mock_step_intercepts_execution() {
        let mut registry = Registry::new();
        registry.register(SleepyWorkflow);
        let (orchestrator, test_engine) = test_client(registry);

        let run_id = orchestrator
            .trigger("sleepy", serde_json::json!({ "seconds": 1 }))
            .await
            .unwrap();

        // Let step-a finish and the task settle into ctx.sleep before mocking
        // step-b — mocking must happen before the real step-b closure runs.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        test_engine
            .mock_step::<i32>(run_id, "step-b", Ok(99))
            .await
            .unwrap();
        test_engine.advance_time(std::time::Duration::from_secs(1));

        let mut snapshot = orchestrator.get_run(run_id).await.unwrap();
        for _ in 0..50 {
            if matches!(snapshot.status, crate::RunStatus::Completed { .. }) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            snapshot = orchestrator.get_run(run_id).await.unwrap();
        }

        match snapshot.status {
            crate::RunStatus::Completed { output } => {
                let out: SleepyOutput = serde_json::from_value(output).unwrap();
                assert_eq!(out.a, 1, "step-a should have run for real");
                assert_eq!(
                    out.b, 99,
                    "step-b should have returned the MOCKED value, not the real 2"
                );
            }
            other => panic!("expected Completed, got {other:?}"),
        }
    }
}

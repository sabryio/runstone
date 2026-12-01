use crate::application::registry::Registry;
use crate::{
    Clock, Context, EventPublisher, EventSubscriber, Paginated, RealClock, RealtimeBus, RunFilter,
    RunId, RunSnapshot, RunStatus, StateStore, StepRecord, WorkflowError, WorkflowInvoker,
};
use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::task::AbortHandle;

/// Per-run entry in `running`. Inserted into the map **synchronously, before**
/// the execution task is spawned — a cancel arriving at any moment either sees
/// the entry (and aborts via `abort`) or has already set `cancelled`, which the
/// task honors as its first action. There is no window where cancellation is
/// silently lost.
#[derive(Default)]
pub(crate) struct RunEntry {
    abort: Mutex<Option<AbortHandle>>,
    cancelled: AtomicBool,
}

impl RunEntry {
    fn request_cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    /// Aborts the task if its handle is attached; returns true when the caller
    /// (not the task's own cleanup) must remove the map entry.
    fn abort_task(&self) -> bool {
        if let Some(handle) = self.abort.lock().take() {
            handle.abort();
            return true;
        }
        false
    }
}

/// Removes `run_id` from the live-run map only when it still holds *this*
/// entry. A retry can install a new entry for the same run id while the
/// previous task is finishing; an unconditional `remove` would then delete the
/// live run's entry, making `drain` report an idle engine and `cancel` miss
/// the run entirely.
fn remove_if_current(
    running: &Mutex<HashMap<RunId, Arc<RunEntry>>>,
    run_id: RunId,
    entry: &Arc<RunEntry>,
) {
    let mut map = running.lock();
    if map
        .get(&run_id)
        .is_some_and(|current| Arc::ptr_eq(current, entry))
    {
        map.remove(&run_id);
    }
}

/// Persists a terminal status and logs the failure instead of swallowing it.
///
/// These writes happen on the execution task's exit path: there is no second
/// writer to fall back to, and a silent failure would leave the run in its
/// previous state (`Running`, `Pending`) with nothing in the logs explaining
/// why. Surfacing it at `error` is what makes a stuck run diagnosable.
async fn persist_status(store: &dyn StateStore, run_id: RunId, status: RunStatus) {
    let target = status.kind();
    if let Err(e) = store.set_status(run_id, status).await {
        tracing::error!(
            run_id = %run_id,
            status = %target,
            error = %e,
            "failed to persist run status; the run stays in its previous state"
        );
    }
}

/// RAII slot for `WorkflowConfig::concurrency_limit`. Acquired on EVERY
/// dispatch path (trigger, event fan-out, schedule fire, retry) and released
/// exactly once when dropped — either at the end of the run's execution task
/// or immediately when admission fails after acquisition. Drop-based release
/// is what keeps the count symmetric; manual increment/decrement pairs are
/// how slots used to leak and erode.
struct SlotGuard {
    counts: Arc<Mutex<HashMap<String, u32>>>,
    workflow: String,
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        if let Some(count) = self.counts.lock().get_mut(&self.workflow) {
            *count = count.saturating_sub(1);
        }
    }
}

/// One subscriber's outcome in an event fan-out (`publish`/`publish_correlated`).
/// Fan-out failures are per-subscriber data now — not just tracing lines — so
/// callers can tell "delivered to everyone" apart from "silently delivered to
/// no one".
#[derive(Debug)]
pub struct FanoutDelivery {
    pub workflow: String,
    pub result: Result<RunId, WorkflowError>,
}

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
    pub(crate) running: Arc<Mutex<HashMap<RunId, Arc<RunEntry>>>>,
    /// Active-run count per workflow name — enforced via SlotGuard.
    active_counts: Arc<Mutex<HashMap<String, u32>>>,
    /// Workflow names currently rejecting new triggers (AdminClient::pause_workflow).
    pub(crate) paused: Arc<Mutex<std::collections::HashSet<String>>>,
    /// Engine-wide: rejects ALL new triggers once AdminClient::drain begins.
    pub(crate) draining: Arc<AtomicBool>,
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

    /// `true` once [`AdminClient::drain`] has been called: the engine admits
    /// no new runs and the HTTP layer reports itself unavailable.
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// `true` when new triggers for `workflow` are rejected by an admin pause.
    pub fn is_paused(&self, workflow: &str) -> bool {
        self.paused.lock().contains(workflow)
    }

    /// Single admission choke point used by every dispatch path (trigger,
    /// event fan-out, schedule fire, retry): drain/pause checks live HERE so a
    /// path cannot silently bypass them.
    fn check_admission(&self, workflow: &str) -> Result<(), WorkflowError> {
        if self.draining.load(Ordering::SeqCst) {
            return Err(WorkflowError::Internal(
                "engine is draining, not accepting new runs".into(),
            ));
        }
        if self.paused.lock().contains(workflow) {
            return Err(WorkflowError::Internal(format!(
                "workflow '{workflow}' is paused"
            )));
        }
        Ok(())
    }

    /// Acquires the workflow's concurrency slot, if it has one. The returned
    /// guard releases the slot exactly once on drop.
    fn acquire_slot(
        &self,
        workflow: &str,
        limit: Option<u32>,
    ) -> Result<Option<SlotGuard>, WorkflowError> {
        let Some(limit) = limit else {
            return Ok(None);
        };
        let mut counts = self.active_counts.lock();
        let count = counts.entry(workflow.to_string()).or_insert(0);
        if *count >= limit {
            return Err(WorkflowError::ConcurrencyLimitReached {
                workflow: workflow.to_string(),
            });
        }
        *count += 1;
        Ok(Some(SlotGuard {
            counts: self.active_counts.clone(),
            workflow: workflow.to_string(),
        }))
    }

    /// Shared pre-flight for direct triggers: admission → run row → slot.
    /// The slot is acquired before `create_run` so store failures release it
    /// via the guard's drop — no manual pairing to get wrong.
    async fn begin_run(
        &self,
        workflow: &str,
        def: &Arc<dyn crate::ErasedWorkflow>,
        input: serde_json::Value,
        event_id: Option<RunId>,
    ) -> Result<(RunId, Option<SlotGuard>), WorkflowError> {
        self.check_admission(workflow)?;
        let slot = self.acquire_slot(workflow, def.config().concurrency_limit)?;
        let run_id = RunId::new();
        match self
            .store
            .create_run(run_id, workflow, input.clone(), event_id)
            .await
        {
            Ok(()) => Ok((run_id, slot)),
            Err(e) => Err(e), // slot drops here — released, not leaked
        }
    }

    pub async fn trigger(
        &self,
        workflow: &str,
        input: serde_json::Value,
    ) -> Result<RunId, WorkflowError> {
        let def = self
            .registry
            .get(workflow)
            .ok_or_else(|| WorkflowError::UnknownWorkflow {
                name: workflow.to_string(),
            })?;
        let (run_id, slot) = self.begin_run(workflow, &def, input.clone(), None).await?;
        self.spawn_execution(run_id, def, input, slot);
        Ok(run_id)
    }

    /// Runs `workflow` at a future time without holding the caller's connection open.
    ///
    /// Pause/drain/concurrency are enforced at FIRE time, not creation time:
    /// a run scheduled before `AdminClient::drain` must not start after drain
    /// reports the engine quiesced.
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
            // Go through the injected Clock, not tokio directly: the test
            // harness's virtual clock can then fast-forward scheduled runs
            // the same way it fast-forwards ctx.sleep.
            this.clock.sleep(delay).await;
            match this.registry.get(&workflow) {
                None => {
                    persist_status(
                        &*this.store,
                        run_id,
                        RunStatus::Failed {
                            error: format!(
                                "scheduled run aborted: workflow '{workflow}' was unregistered before fire time"
                            ),
                        },
                    )
                    .await;
                }
                Some(def) => {
                    let fired = async {
                        this.check_admission(&workflow)?;
                        let slot = this.acquire_slot(&workflow, def.config().concurrency_limit)?;
                        Ok::<_, WorkflowError>(slot)
                    };
                    match fired.await {
                        Ok(slot) => this.spawn_execution(run_id, def, input, slot),
                        Err(e) => {
                            persist_status(
                                &*this.store,
                                run_id,
                                RunStatus::Failed {
                                    error: e.to_string(),
                                },
                            )
                            .await;
                        }
                    }
                }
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

    /// Triggers `workflow` at most once per `key`, even under concurrent calls.
    ///
    /// The fast path checks the existing key; the race path relies on an
    /// atomic put-if-absent. A caller that loses the race cancels its
    /// duplicate run and returns the canonical winner's id — every concurrent
    /// caller observes the same run for the same key.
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
        match self
            .store
            .put_idempotency_key_if_absent(key, run_id)
            .await?
        {
            // We own the key.
            None => Ok(run_id),
            // Lost the race — `winner` is canonical for this key. Cancel our
            // duplicate so it doesn't double-apply side effects.
            Some(winner) => {
                tracing::warn!(key, loser = %run_id, winner = %winner, "idempotency key claimed concurrently; cancelling duplicate run");
                if let Err(e) = self.cancel(run_id).await {
                    tracing::warn!(
                        run_id = %run_id,
                        error = %e,
                        "could not cancel duplicate run after losing the idempotency race; it may still execute"
                    );
                }
                Ok(winner)
            }
        }
    }

    pub async fn publish(
        &self,
        name: &str,
        payload: serde_json::Value,
    ) -> Result<(RunId, Vec<FanoutDelivery>), WorkflowError> {
        self.publish_correlated(name, None, payload).await
    }

    /// Publishes an event and fans out to subscribed workflows. Returns the
    /// event id plus a per-subscriber delivery report — subscriber failures
    /// are data on the success path, not only log lines, so callers can
    /// distinguish "delivered to all" from "delivered to no one".
    pub async fn publish_correlated(
        &self,
        name: &str,
        correlation_id: Option<&str>,
        payload: serde_json::Value,
    ) -> Result<(RunId, Vec<FanoutDelivery>), WorkflowError> {
        let event_id = RunId::new();
        self.publisher
            .publish(name, correlation_id, payload.clone())
            .await?;
        let mut deliveries = Vec::new();
        for sub in self.registry.subscribers_for(name) {
            let input = (sub.map)(payload.clone());
            let result = self
                .trigger_with_event(&sub.workflow, input, event_id)
                .await;
            if let Err(e) = &result {
                tracing::error!(event = name, workflow = %sub.workflow, error = %e, "subscriber trigger failed");
            }
            deliveries.push(FanoutDelivery {
                workflow: sub.workflow.clone(),
                result,
            });
        }
        Ok((event_id, deliveries))
    }

    /// Like `trigger`, but stamps the run with the event that caused it.
    async fn trigger_with_event(
        &self,
        workflow: &str,
        input: serde_json::Value,
        event_id: RunId,
    ) -> Result<RunId, WorkflowError> {
        let def = self
            .registry
            .get(workflow)
            .ok_or_else(|| WorkflowError::UnknownWorkflow {
                name: workflow.to_string(),
            })?;
        let (run_id, slot) = self
            .begin_run(workflow, &def, input.clone(), Some(event_id))
            .await?;
        self.spawn_execution(run_id, def, input, slot);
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

    /// Aborts a running task (if any) and marks the run `Cancelled`. If the
    /// run already reached a terminal state the store rejects the transition —
    /// cancelling must never destroy a `Completed` result.
    pub async fn cancel(&self, id: RunId) -> Result<(), WorkflowError> {
        let entry = self.running.lock().get(&id).cloned();
        if let Some(entry) = &entry {
            // Flag FIRST, then abort: whichever side of the registration race
            // we land on, the task either sees the flag or gets aborted.
            entry.request_cancel();
            if entry.abort_task() {
                // The aborted task never reaches its own cleanup.
                remove_if_current(&self.running, id, entry);
            }
        }
        self.store.set_status(id, RunStatus::Cancelled).await
    }

    /// Re-runs from the last checkpointed step — cached steps replay instantly
    /// via Context::step, only the previously failed step (and onward) re-executes.
    ///
    /// Only terminal runs can be retried; retrying a live run would execute it
    /// twice concurrently against one step cache. The status flip itself is a
    /// compare-and-set (`StateStore::restart`), so two concurrent retries of
    /// the same run still produce exactly one execution. Admission and
    /// concurrency slots apply to retries exactly as to fresh triggers.
    pub async fn retry(&self, id: RunId) -> Result<(), WorkflowError> {
        let snapshot = self.store.get_run(id).await?;
        if !snapshot.status.is_terminal() {
            return Err(WorkflowError::Internal(format!(
                "cannot retry run {id}: status is '{}' — only failed/cancelled/completed runs can be retried",
                snapshot.status.label()
            )));
        }
        let def = self.registry.get(&snapshot.workflow).ok_or_else(|| {
            WorkflowError::UnknownWorkflow {
                name: snapshot.workflow.clone(),
            }
        })?;
        self.check_admission(&snapshot.workflow)?;
        // Slot BEFORE the status flip: a limit-saturated retry must not leave
        // the run looking Running when nothing executes.
        let slot = self.acquire_slot(&snapshot.workflow, def.config().concurrency_limit)?;
        self.store.restart(id).await?;
        self.spawn_execution(id, def, snapshot.input, slot);
        Ok(())
    }

    fn spawn_execution(
        &self,
        run_id: RunId,
        def: Arc<dyn crate::ErasedWorkflow>,
        input: serde_json::Value,
        slot: Option<SlotGuard>,
    ) {
        let store = self.store.clone();
        let publisher = self.publisher.clone();
        let subscriber = self.subscriber.clone();
        let realtime_bus = self.realtime_bus.clone();
        let this = self.clone();
        let running = self.running.clone();
        let clock = self.clock.clone();

        // Register BEFORE spawning so no cancel can slip past unobserved.
        let entry = Arc::new(RunEntry::default());
        self.running.lock().insert(run_id, entry.clone());
        let entry_task = Arc::clone(&entry);
        let running_task = Arc::clone(&running);

        let handle = tokio::spawn(async move {
            // Move the concurrency slot into the task so it lives for the
            // whole execution and drops on every exit path (completion, error,
            // abort). Without this binding the guard would drop the moment
            // spawn_execution returns, releasing the slot before any work ran.
            let _slot = slot;

            // A cancel that raced registration flagged us before we could be
            // aborted — honor it without touching state or executing steps.
            if entry_task.cancelled.load(Ordering::SeqCst) {
                remove_if_current(&running_task, run_id, &entry_task);
                return;
            }

            let config = def.config();
            let ctx = Context::new(
                run_id,
                store.clone(),
                publisher,
                subscriber,
                Arc::new(this.clone()) as Arc<dyn WorkflowInvoker>,
                clock.clone(),
                realtime_bus,
            );

            // Claim the run atomically. `Pending → Running` for a fresh
            // trigger/schedule; a retry has already set `Running` via
            // `restart`. A terminal run (cancelled between `create_run` and
            // here) returns `false` and must not execute.
            match store.begin_execution(run_id).await {
                Ok(true) => {}
                Ok(false) => {
                    remove_if_current(&running_task, run_id, &entry_task);
                    return;
                }
                Err(e) => {
                    tracing::warn!(run_id = %run_id, error = %e, "could not start run; skipping execution");
                    remove_if_current(&running_task, run_id, &entry_task);
                    return;
                }
            }

            // Cancel may have landed between the flag check above and the
            // claim; its `Cancelled` must not be undone by a late start.
            if entry_task.cancelled.load(Ordering::SeqCst) {
                persist_status(&*store, run_id, RunStatus::Cancelled).await;
                remove_if_current(&running_task, run_id, &entry_task);
                return;
            }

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
                        break Err(e);
                    }
                    Err(_) => {
                        let delay = config.retry.backoff.delay_for(attempt);
                        // Injected Clock: retry backoff is fast-forwardable in
                        // tests exactly like ctx.sleep, and a custom clock can
                        // compress it in production too.
                        clock.sleep(delay).await;
                        continue;
                    }
                }
            };

            match result {
                Ok(output) => {
                    persist_status(&*store, run_id, RunStatus::Completed { output }).await;
                }
                Err(e) => {
                    persist_status(
                        &*store,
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
                    // Only serialize when we are actually going to emit: a
                    // failure handler that re-emitted would recurse forever.
                    let payload = if is_failure_handler {
                        None
                    } else {
                        match serde_json::to_value(crate::RunFailedPayload {
                            error: crate::RunFailedError {
                                message: e.to_string(),
                                name: "WorkflowError".into(),
                            },
                            workflow_id: def.name().to_string(),
                            run_id,
                            input: input.clone(),
                        }) {
                            Ok(payload) => Some(payload),
                            Err(ser_err) => {
                                tracing::error!(
                                    run_id = %run_id,
                                    error = %ser_err,
                                    "could not serialize the workflow/run.failed payload; no failure event emitted"
                                );
                                None
                            }
                        }
                    };
                    if let Some(payload) = payload {
                        // Use the orchestrator (not the raw bus) so
                        // publish_correlated fans out to subscribed workflows.
                        if let Err(pub_err) = this
                            .publish_correlated("workflow/run.failed", None, payload)
                            .await
                        {
                            tracing::error!(
                                run_id = %run_id,
                                error = %pub_err,
                                "could not emit workflow/run.failed; failure handlers were not notified"
                            );
                        }
                    }
                }
            }
            remove_if_current(&running, run_id, &entry_task);
        });

        *entry.abort.lock() = Some(handle.abort_handle());
        // Close the last gap: cancel flagged us while the handle was being
        // attached. Abort now and take over cleanup, since the flag check at
        // task start has already been passed.
        if entry.cancelled.load(Ordering::SeqCst) && entry.abort_task() {
            remove_if_current(&self.running, run_id, &entry);
        }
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
        // Mark the sub-run Running before executing it: without this the row
        // sat in `Pending` for the whole (possibly long) synchronous call, so
        // /metrics and GET /runs showed a phantom queued run — and the
        // lifecycle table (Pending → Completed) rejects the shortcut anyway.
        self.store.set_status(run_id, RunStatus::Running).await?;
        let ctx = Context::new(
            run_id,
            self.store.clone(),
            self.publisher.clone(),
            self.subscriber.clone(),
            Arc::new(self.clone()) as Arc<dyn WorkflowInvoker>,
            self.clock.clone(),
            self.realtime_bus.clone(),
        );
        let output = match def.run_erased(ctx, input).await {
            Ok(output) => {
                self.store
                    .set_status(
                        run_id,
                        RunStatus::Completed {
                            output: output.clone(),
                        },
                    )
                    .await?;
                output
            }
            // Without this branch a failed sub-call stayed `Pending` forever,
            // haunting /metrics and GET /runs with phantom rows.
            Err(e) => {
                persist_status(
                    &*self.store,
                    run_id,
                    RunStatus::Failed {
                        error: e.to_string(),
                    },
                )
                .await;
                return Err(e);
            }
        };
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
// Tests
// ============================================================================

/// Orchestrator regression tests. The reusable harness (`TestEngine`,
/// `test_client`) lives in [`crate::application::testing`] so downstream
/// crates get it too via the `testing` feature.
#[cfg(test)]
mod test {
    use crate::application::Registry;
    use crate::{
        Orchestrator, Paginated, RealClock, RunFilter, RunId, RunSnapshot, StateStore, StepRecord,
        WorkflowError,
    };
    use crate::{RunStatus, application::testing::test_client};

    // ========================================================================
    // Shared fixtures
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

    // ========================================================================
    // Regression tests — each pins a bug found in the 2026-08-25 review.
    // ========================================================================

    use async_trait::async_trait;
    use parking_lot::Mutex;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    /// Global gate registry: workflows park on a `watch` channel keyed by
    /// workflow name; tests release them with [`open_gate`]. A watch channel
    /// (unlike `Notify::notify_waiters`) remembers the release, so opening a
    /// gate before the workflow parks cannot lose the wakeup.
    type GateMap = HashMap<
        String,
        (
            tokio::sync::watch::Sender<bool>,
            tokio::sync::watch::Receiver<bool>,
        ),
    >;

    fn gates() -> &'static Mutex<GateMap> {
        static GATES: std::sync::OnceLock<Mutex<GateMap>> = std::sync::OnceLock::new();
        GATES.get_or_init(|| Mutex::new(HashMap::new()))
    }

    fn gate_rx(name: &str) -> tokio::sync::watch::Receiver<bool> {
        gates()
            .lock()
            .entry(name.to_string())
            .or_insert_with(|| tokio::sync::watch::channel(false))
            .1
            .clone()
    }

    fn open_gate(name: &str) {
        let mut map = gates().lock();
        let (tx, _) = map
            .entry(name.to_string())
            .or_insert_with(|| tokio::sync::watch::channel(false));
        let _ = tx.send(true);
    }

    async fn wait_at_gate(name: &str) {
        let mut rx = gate_rx(name);
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    #[derive(Debug, serde::Serialize, serde::Deserialize)]
    struct GateInput {
        gate: bool,
        fail: bool,
    }

    /// Generates a gated workflow: optionally fails fast (`fail`) or parks on
    /// a test-controlled gate (`gate`) BEFORE recording any step, then runs
    /// one checkpointed step and completes.
    macro_rules! gated_workflow {
        ($ty:ident, $name:literal, $limit:expr) => {
            struct $ty;
            impl crate::Workflow for $ty {
                const NAME: &'static str = $name;
                type Input = GateInput;
                type Output = serde_json::Value;

                fn config(&self) -> crate::WorkflowConfig {
                    crate::WorkflowConfig {
                        concurrency_limit: $limit,
                        ..Default::default()
                    }
                }

                fn run(
                    &self,
                    ctx: crate::Context,
                    input: Self::Input,
                ) -> futures::future::BoxFuture<
                    'static,
                    Result<Self::Output, crate::WorkflowError>,
                > {
                    Box::pin(async move {
                        if input.fail {
                            return Err(WorkflowError::Fatal {
                                step: "fail-switch".into(),
                                cause: "intentional failure".into(),
                            });
                        }
                        if input.gate {
                            wait_at_gate($name).await;
                        }
                        ctx.step("after-gate", || async { Ok(1i32) }).await?;
                        Ok(serde_json::json!({ "ok": true }))
                    })
                }
            }
        };
    }

    gated_workflow!(GateWf, "gate_wf", None);
    gated_workflow!(GateWfRetry, "gate_wf_retry", None);
    gated_workflow!(GateWfLimit1, "gate_l1", Some(1));
    gated_workflow!(GateWfLimit2, "gate_l2", Some(2));

    /// Completes after ~120ms of REAL time (raw tokio sleep inside the step
    /// closure deliberately bypasses TestClock) — slow enough that concurrent
    /// duplicates are still running when idempotency cancels them.
    struct SlowWf;
    impl crate::Workflow for SlowWf {
        const NAME: &'static str = "slow";
        type Input = serde_json::Value;
        type Output = serde_json::Value;

        fn run(
            &self,
            ctx: crate::Context,
            _input: Self::Input,
        ) -> futures::future::BoxFuture<'static, Result<Self::Output, WorkflowError>> {
            Box::pin(async move {
                let v: i32 = ctx
                    .step("s1", || async {
                        tokio::time::sleep(Duration::from_millis(120)).await;
                        Ok(1)
                    })
                    .await?;
                ctx.step("s2", || async { Ok(v * 2) }).await?;
                Ok(serde_json::json!({ "done": true }))
            })
        }
    }

    /// Completes instantly (no sleeps).
    struct FastOkWf;
    impl crate::Workflow for FastOkWf {
        const NAME: &'static str = "fast_ok";
        type Input = serde_json::Value;
        type Output = serde_json::Value;

        fn run(
            &self,
            ctx: crate::Context,
            _input: Self::Input,
        ) -> futures::future::BoxFuture<'static, Result<Self::Output, WorkflowError>> {
            Box::pin(async move {
                ctx.step("work", || async { Ok("done".to_string()) })
                    .await?;
                Ok(serde_json::json!({ "done": true }))
            })
        }
    }

    /// Always fails fatally (no retries).
    struct CalleeWf;
    impl crate::Workflow for CalleeWf {
        const NAME: &'static str = "callee";
        type Input = serde_json::Value;
        type Output = serde_json::Value;

        fn run(
            &self,
            ctx: crate::Context,
            _input: Self::Input,
        ) -> futures::future::BoxFuture<'static, Result<Self::Output, WorkflowError>> {
            Box::pin(async move {
                ctx.step("boom", || async {
                    Err::<i32, _>(WorkflowError::Fatal {
                        step: "boom".into(),
                        cause: "callee always fails".into(),
                    })
                })
                .await?;
                unreachable!()
            })
        }
    }

    /// Calls `callee` via ctx.call and propagates the error.
    struct CallerWf;
    impl crate::Workflow for CallerWf {
        const NAME: &'static str = "caller";
        type Input = serde_json::Value;
        type Output = serde_json::Value;

        fn run(
            &self,
            ctx: crate::Context,
            _input: Self::Input,
        ) -> futures::future::BoxFuture<'static, Result<Self::Output, WorkflowError>> {
            Box::pin(async move {
                let out: serde_json::Value = ctx.call("callee", serde_json::json!({})).await?;
                Ok(out)
            })
        }
    }

    /// Store wrapper whose create_run can be made to fail — reproduces the
    /// production condition (fallible StateStore) under which the old
    /// manual slot increment leaked permanently.
    struct FlakyStore {
        inner: Arc<crate::adapters::memory::MemoryStateStore>,
        fail_creates: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl crate::ports::RunReader for FlakyStore {
        async fn get_run(&self, id: RunId) -> Result<RunSnapshot, WorkflowError> {
            self.inner.get_run(id).await
        }
        async fn list_runs(
            &self,
            filter: RunFilter,
        ) -> Result<Paginated<RunSnapshot>, WorkflowError> {
            self.inner.list_runs(filter).await
        }
        async fn history(&self, id: RunId) -> Result<Vec<StepRecord>, WorkflowError> {
            self.inner.history(id).await
        }
    }

    #[async_trait]
    impl StateStore for FlakyStore {
        async fn create_run(
            &self,
            id: RunId,
            workflow: &str,
            input: serde_json::Value,
            event_id: Option<RunId>,
        ) -> Result<(), WorkflowError> {
            if self.fail_creates.load(Ordering::SeqCst) {
                return Err(WorkflowError::Internal("simulated storage outage".into()));
            }
            self.inner.create_run(id, workflow, input, event_id).await
        }
        async fn record_step(&self, record: StepRecord) -> Result<(), WorkflowError> {
            self.inner.record_step(record).await
        }
        async fn get_step_result(
            &self,
            run: RunId,
            step: &str,
        ) -> Result<Option<Result<serde_json::Value, String>>, WorkflowError> {
            self.inner.get_step_result(run, step).await
        }
        async fn set_status(&self, id: RunId, status: RunStatus) -> Result<(), WorkflowError> {
            self.inner.set_status(id, status).await
        }
        async fn find_by_idempotency_key(&self, key: &str) -> Result<Option<RunId>, WorkflowError> {
            self.inner.find_by_idempotency_key(key).await
        }
        async fn put_idempotency_key(&self, key: &str, run: RunId) -> Result<(), WorkflowError> {
            self.inner.put_idempotency_key(key, run).await
        }
        async fn put_idempotency_key_if_absent(
            &self,
            key: &str,
            run: RunId,
        ) -> Result<Option<RunId>, WorkflowError> {
            self.inner.put_idempotency_key_if_absent(key, run).await
        }
    }

    /// Polls until `pred` holds; panics with the last status after 5s.
    async fn wait_until_run(
        orch: &Orchestrator,
        id: RunId,
        what: &str,
        pred: impl Fn(&RunSnapshot) -> bool,
    ) -> RunSnapshot {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let snap = orch.get_run(id).await.expect("run row exists");
            if pred(&snap) {
                return snap;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for run to be {what}; last status: {}",
                snap.status.label()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_status(orch: &Orchestrator, id: RunId, want: &str) -> RunSnapshot {
        wait_until_run(orch, id, want, |s| s.status.label() == want).await
    }

    /// Like [`wait_status`], but fast-forwards virtual time between polls.
    /// Scheduled runs and retry backoff go through the injected `Clock`, so a
    /// test waiting on them advances time instead of sleeping on the wall
    /// clock — and the wait stays deterministic.
    async fn wait_status_advancing(
        orch: &Orchestrator,
        te: &crate::application::testing::TestEngine,
        id: RunId,
        want: &str,
    ) -> RunSnapshot {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let snap = orch.get_run(id).await.expect("run row exists");
            if snap.status.label() == want {
                return snap;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for run to be {want}; last status: {}",
                snap.status.label()
            );
            // Let the task reach its Clock::sleep, then jump virtual time.
            tokio::time::sleep(Duration::from_millis(10)).await;
            te.advance_time(Duration::from_secs(1));
        }
    }

    /// FINDING 2a: a failed `create_run` must not consume a concurrency slot.
    /// Old code incremented before the store call and never released on error.
    #[tokio::test]
    async fn store_failure_does_not_leak_concurrency_slot() {
        let store = Arc::new(FlakyStore {
            inner: crate::adapters::memory::MemoryStateStore::new(),
            fail_creates: std::sync::atomic::AtomicBool::new(true),
        });
        let bus = crate::adapters::memory::MemoryEventBus::new();
        let mut registry = Registry::new();
        registry.register(GateWfLimit1);
        let orch = Orchestrator::with_clock(
            registry,
            store.clone(),
            bus.clone(),
            bus,
            Arc::new(crate::BroadcastRealtimeBus::new()),
            Arc::new(RealClock),
        );

        // Fails at create_run…
        let err = orch
            .trigger("gate_l1", serde_json::json!({"gate": false, "fail": false}))
            .await
            .expect_err("store is failing");
        assert!(err.to_string().contains("storage outage"));

        // …and the slot survived: a normal trigger is still admitted.
        store.fail_creates.store(false, Ordering::SeqCst);
        let ok = orch
            .trigger("gate_l1", serde_json::json!({"gate": true, "fail": false}))
            .await
            .expect("slot must not be leaked by the failed trigger");
        wait_status(&orch, ok, "running").await;

        // Accounting is exact: limit 1 with one active run → next is rejected.
        let second = orch
            .trigger("gate_l1", serde_json::json!({"gate": false, "fail": false}))
            .await;
        assert!(
            matches!(second, Err(WorkflowError::ConcurrencyLimitReached { .. })),
            "second trigger should hit the limit while first is running, got {second:?}"
        );

        open_gate("gate_l1");
        wait_status(&orch, ok, "completed").await;
    }

    /// FINDING 2b: scheduled runs must acquire a concurrency slot like any
    /// other dispatch path. Old code decremented on completion without ever
    /// incrementing, eroding other runs' slots.
    #[tokio::test]
    async fn scheduled_runs_count_toward_concurrency_limit() {
        let mut registry = Registry::new();
        registry.register(GateWfLimit2);
        let (orch, te) = test_client(registry);

        let manual = orch
            .trigger("gate_l2", serde_json::json!({"gate": true, "fail": false}))
            .await
            .unwrap();
        wait_status(&orch, manual, "running").await;

        use chrono::Utc;
        let scheduled = orch
            .schedule(
                "gate_l2",
                serde_json::json!({"gate": true, "fail": false}),
                Utc::now() + chrono::Duration::milliseconds(80),
            )
            .await
            .unwrap();
        // Scheduling goes through the injected Clock, so the test advances
        // virtual time instead of sleeping on the wall clock.
        wait_status_advancing(&orch, &te, scheduled, "running").await;

        // Both slots taken → third trigger rejected.
        let third = orch
            .trigger("gate_l2", serde_json::json!({"gate": false, "fail": false}))
            .await;
        assert!(
            matches!(third, Err(WorkflowError::ConcurrencyLimitReached { .. })),
            "scheduled run must hold a slot; got {third:?}"
        );

        open_gate("gate_l2");
        wait_status(&orch, manual, "completed").await;
        wait_status(&orch, scheduled, "completed").await;

        // Slots returned cleanly — no erosion, no leak.
        let again = orch
            .trigger("gate_l2", serde_json::json!({"gate": false, "fail": false}))
            .await
            .expect("slots must be fully released after both runs finish");
        wait_status(&orch, again, "completed").await;
    }

    /// FINDING 6: a run scheduled BEFORE drain must not execute AFTER drain.
    #[tokio::test]
    async fn drain_prevents_scheduled_runs_from_firing() {
        let mut registry = Registry::new();
        registry.register(GateWf);
        let (orch, te) = test_client(registry);

        use chrono::Utc;
        let scheduled = orch
            .schedule(
                "gate_wf",
                serde_json::json!({"gate": false, "fail": false}),
                Utc::now() + chrono::Duration::milliseconds(150),
            )
            .await
            .unwrap();

        // Nothing in flight → drain succeeds immediately.
        crate::AdminClient::new(orch.clone())
            .drain(Duration::from_millis(500))
            .await
            .unwrap();

        // Fire time passes while drained → run fails closed instead of starting.
        te.advance_time(Duration::from_millis(400));
        let snap = wait_status_advancing(&orch, &te, scheduled, "failed").await;
        match snap.status {
            RunStatus::Failed { error } => {
                assert!(
                    error.contains("draining"),
                    "should fail with the draining admission error, got: {error}"
                );
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    /// A run cancelled while still queued must never execute at fire time —
    /// `Cancelled → Running` is a legal *retry* transition, so the scheduled
    /// path has to refuse it explicitly.
    #[tokio::test]
    async fn cancelled_scheduled_run_never_executes() {
        let mut registry = Registry::new();
        registry.register(GateWf);
        let (orch, te) = test_client(registry);

        use chrono::Utc;
        let scheduled = orch
            .schedule(
                "gate_wf",
                serde_json::json!({"gate": false, "fail": false}),
                Utc::now() + chrono::Duration::milliseconds(100),
            )
            .await
            .unwrap();

        orch.cancel(scheduled).await.unwrap();

        // Fire time passes after the cancel.
        te.advance_time(Duration::from_millis(300));
        tokio::time::sleep(Duration::from_millis(50)).await;

        let snap = orch.get_run(scheduled).await.unwrap();
        assert_eq!(
            snap.status.label(),
            "cancelled",
            "cancel before fire time must win over the scheduled start"
        );
        assert!(
            te.store_history_is_empty(scheduled).await,
            "no step may run for a cancelled scheduled run"
        );
    }

    /// FINDING 3: cancel racing task registration must not be lost — final
    /// status stays Cancelled, no steps execute, and `running` drains clean.
    #[tokio::test]
    async fn cancel_beats_registration_race() {
        let mut registry = Registry::new();
        registry.register(GateWf);
        let (orch, te) = test_client(registry);

        let run_id = orch
            .trigger("gate_wf", serde_json::json!({"gate": true, "fail": false}))
            .await
            .unwrap();

        // Task has started and parked on the gate; cancel now.
        tokio::time::sleep(Duration::from_millis(30)).await;
        orch.cancel(run_id).await.unwrap();

        // Even after releasing the gate, the cancelled run must stay cancelled.
        open_gate("gate_wf");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let snap = orch.get_run(run_id).await.unwrap();
        assert_eq!(
            snap.status.label(),
            "cancelled",
            "cancel must win over late execution"
        );
        assert!(
            te.store_history_is_empty(run_id).await,
            "a cancelled run must not record steps"
        );

        // The running-map entry was cleaned up (drain would otherwise spin).
        crate::AdminClient::new(orch.clone())
            .drain(Duration::from_secs(1))
            .await
            .expect("drain should observe an idle engine — stale entries mean cleanup failed");
    }

    /// FINDING 4: concurrent trigger_idempotent calls share ONE canonical run.
    #[tokio::test]
    async fn idempotent_trigger_is_atomic_under_concurrency() {
        let mut registry = Registry::new();
        registry.register(SlowWf);
        let (orch, _te) = test_client(registry);

        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let orch = orch.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                orch.trigger_idempotent("order-42", "slow", serde_json::json!({}))
                    .await
                    .expect("idempotent trigger should not error")
            }));
        }
        let mut ids = Vec::new();
        for t in tasks {
            ids.push(t.await.unwrap());
        }
        let unique: std::collections::HashSet<RunId> = ids.iter().copied().collect();
        assert_eq!(
            unique.len(),
            1,
            "all callers must see the same run: {ids:?}"
        );

        // Exactly one run does real work; losers are cancelled.
        let page = orch
            .list_runs(RunFilter {
                workflow: Some("slow".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        let active: Vec<_> = page
            .items
            .iter()
            .filter(|r| !matches!(r.status, RunStatus::Cancelled))
            .collect();
        assert_eq!(
            active.len(),
            1,
            "idempotency key must map to exactly one non-cancelled run"
        );
    }

    /// FINDING 5: a failed ctx.call sub-run must land in Failed, not linger
    /// as Pending forever.
    #[tokio::test]
    async fn failed_ctx_call_marks_subrun_failed() {
        let mut registry = Registry::new();
        registry.register(CallerWf);
        registry.register(CalleeWf);
        let (orch, _te) = test_client(registry);

        let caller_run = orch.trigger("caller", serde_json::json!({})).await.unwrap();
        let snap = wait_status(&orch, caller_run, "failed").await;
        assert!(
            matches!(snap.status, RunStatus::Failed { .. }),
            "caller should fail from callee's error"
        );

        let page = orch
            .list_runs(RunFilter {
                workflow: Some("callee".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1, "one sub-run expected");
        assert!(
            matches!(page.items[0].status, RunStatus::Failed { .. }),
            "sub-run must be Failed, got {} — Pending means phantom row",
            page.items[0].status.label()
        );
    }

    /// FINDING 7: retrying a live run must be refused — it would execute the
    /// same run twice concurrently against one step cache.
    #[tokio::test]
    async fn retry_refused_while_run_is_live() {
        // Distinct workflow/gate name: the gate registry is process-global and
        // tests run in parallel — sharing `gate_wf` with the cancel-race test
        // would leak its opened state into this test.
        let mut registry = Registry::new();
        registry.register(GateWfRetry);
        let (orch, _te) = test_client(registry);

        let run_id = orch
            .trigger(
                "gate_wf_retry",
                serde_json::json!({"gate": true, "fail": false}),
            )
            .await
            .unwrap();
        wait_status(&orch, run_id, "running").await;

        let err = orch
            .retry(run_id)
            .await
            .expect_err("retrying a RUNNING run must be refused");
        assert!(err.to_string().contains("cannot retry"));

        open_gate("gate_wf_retry");
        wait_status(&orch, run_id, "completed").await;

        // Terminal runs remain retryable (requeue semantics).
        orch.retry(run_id)
            .await
            .expect("terminal runs are retryable");
        wait_status(&orch, run_id, "completed").await;
    }

    /// FINDING 9: terminal results are immutable — cancelling a completed run
    /// is rejected and destroys nothing.
    #[tokio::test]
    async fn cancel_after_complete_is_rejected() {
        let mut registry = Registry::new();
        registry.register(SlowWf);
        let (orch, _te) = test_client(registry);

        let run_id = orch.trigger("slow", serde_json::json!({})).await.unwrap();
        let done = wait_status(&orch, run_id, "completed").await;
        let output = match &done.status {
            RunStatus::Completed { output } => output.clone(),
            other => panic!("expected completed, got {}", other.label()),
        };

        let err = orch
            .cancel(run_id)
            .await
            .expect_err("cancelling a COMPLETED run must be rejected");
        assert!(matches!(err, WorkflowError::InvalidTransition { .. }));

        let after = orch.get_run(run_id).await.unwrap();
        assert_eq!(
            after.status.label(),
            "completed",
            "status must survive the rejected cancel"
        );
        assert_eq!(
            match &after.status {
                RunStatus::Completed { output } => Some(output.clone()),
                _ => None,
            },
            Some(output),
            "the stored result must be intact"
        );
    }

    /// FINDING 11: publish reports per-subscriber delivery outcomes instead of
    /// logging failures into a void success.
    #[tokio::test]
    async fn publish_reports_failed_deliveries() {
        let mut registry = Registry::new();
        registry.register(FastOkWf);
        registry.subscribe("evt", "fast_ok", |p| p);
        // Subscription pointing at a workflow nobody registered:
        registry.subscribe("evt", "ghost_wf", |p| p);
        let (orch, _te) = test_client(registry);

        let (event_id, deliveries) = orch
            .publish_correlated("evt", None, serde_json::json!({"k": 1}))
            .await
            .unwrap();

        assert_eq!(deliveries.len(), 2);
        for d in &deliveries {
            match d.workflow.as_str() {
                "fast_ok" => {
                    let run_id = d.result.as_ref().expect("registered workflow triggers");
                    let snap = orch.get_run(*run_id).await.unwrap();
                    assert_eq!(snap.event_id, Some(event_id), "run stamped with event id");
                }
                "ghost_wf" => {
                    assert!(
                        matches!(&d.result, Err(WorkflowError::UnknownWorkflow { name }) if name == "ghost_wf"),
                        "unregistered subscriber must surface as failure, got {:?}",
                        d.result
                    );
                }
                other => panic!("unexpected delivery target {other}"),
            }
        }
    }

    /// FINDING 1 (engine side): when a remote workflow's last worker leaves,
    /// its outstanding lease resolves immediately as failed — no multi-day hang.
    #[tokio::test]
    async fn last_worker_disconnect_fails_outstanding_lease() {
        use crate::{
            BackoffStrategy, RemoteHub, RemoteWorkflow, RetryPolicy, WorkflowRegistration,
        };

        let hub = RemoteHub::new();
        let registry = Registry::new();
        hub.register_worker(
            "w1".to_string(),
            vec![WorkflowRegistration {
                name: "remote_wf".to_string(),
                concurrency_limit: None,
            }],
            &registry,
        );
        // Re-register with a fast retry policy so the post-disconnect attempts
        // exhaust quickly (the default would back off for seconds).
        registry.register_remote(
            "remote_wf".to_string(),
            Arc::new(
                RemoteWorkflow::new_dynamic("remote_wf".to_string(), hub.clone()).with_config(
                    crate::WorkflowConfig {
                        retry: RetryPolicy {
                            max_attempts: 2,
                            backoff: BackoffStrategy::Fixed(Duration::from_millis(10)),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                ),
            ),
        );

        let (orch, te) = test_client(registry.clone());
        let run_id = orch
            .trigger("remote_wf", serde_json::json!({"x": 1}))
            .await
            .unwrap();
        wait_status(&orch, run_id, "running").await;

        // Simulate the worker taking the lease, then dying without completing.
        let lease = hub
            .poll("remote_wf", Duration::from_secs(2))
            .await
            .unwrap()
            .expect("lease should be queued");
        assert_eq!(lease.run_id, run_id);
        assert_eq!(hub.pending_count(), 1, "dispatch awaiting completion");

        hub.unregister_worker("w1", &registry);

        // Retry backoff runs on the injected clock — advance virtual time.
        let snap = wait_status_advancing(&orch, &te, run_id, "failed").await;
        match &snap.status {
            RunStatus::Failed { error } => {
                assert!(
                    error.contains("workers remaining") || error.contains("not registered"),
                    "failure should trace back to the disconnect, got: {error}"
                );
            }
            other => panic!("expected failed, got {}", other.label()),
        }
        assert_eq!(
            hub.pending_count(),
            0,
            "disconnect must not strand pending completions"
        );
    }
}

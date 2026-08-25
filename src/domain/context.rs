use crate::domain::event::Event;
use crate::domain::realtime::RealtimeContext;
use crate::domain::types::{JoinPolicy, RunId, StepRecord, WorkflowError};
use crate::ports::{
    Clock, EventPublisher, EventSubscriber, RealtimeBus, StateStore, WorkflowInvoker,
};
use chrono::Utc;
use futures::StreamExt;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// ISP: exactly the primitives a workflow author needs — step, sleep,
/// wait_for_event, parallel, call, spawn, log — nothing about persistence
/// wiring or transport leaks through this type.
#[derive(Clone)]
pub struct Context {
    run_id: RunId,
    store: Arc<dyn StateStore>,
    publisher: Arc<dyn EventPublisher>,
    subscriber: Arc<dyn EventSubscriber>,
    invoker: Arc<dyn WorkflowInvoker>,
    clock: Arc<dyn Clock>,
    pub(crate) realtime_bus: Arc<dyn RealtimeBus>,
}

impl Context {
    pub fn new(
        run_id: RunId,
        store: Arc<dyn StateStore>,
        publisher: Arc<dyn EventPublisher>,
        subscriber: Arc<dyn EventSubscriber>,
        invoker: Arc<dyn WorkflowInvoker>,
        clock: Arc<dyn Clock>,
        realtime_bus: Arc<dyn RealtimeBus>,
    ) -> Self {
        Self {
            run_id,
            store,
            publisher,
            subscriber,
            invoker,
            clock,
            realtime_bus,
        }
    }

    pub fn run_id(&self) -> RunId {
        self.run_id
    }

    pub fn realtime(&self) -> RealtimeContext<'_> {
        RealtimeContext { ctx: self }
    }

    /// Checkpointed unit of work. On replay (crash/retry), a cached result is
    /// returned without re-invoking `f` — this is what makes retries cheap
    /// and side-effect-safe.
    pub async fn step<F, Fut, T>(&self, name: &str, f: F) -> Result<T, WorkflowError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, WorkflowError>>,
        T: Serialize + DeserializeOwned,
    {
        // Replay-on-crash only applies to a cached SUCCESS. A cached failure
        // must NOT short-circuit here — if it did, retry()/requeue_dead_letter()
        // could never actually re-run a previously-failed step.
        if let Some(Ok(json)) = self.store.get_step_result(self.run_id, name).await? {
            return serde_json::from_value(json)
                .map_err(|e| WorkflowError::Internal(e.to_string()));
        }

        let outcome = f().await;
        let record = match &outcome {
            Ok(value) => StepRecord {
                run_id: self.run_id,
                name: name.to_string(),
                attempt: 1,
                result: Ok(serde_json::to_value(value)
                    .map_err(|e| WorkflowError::Internal(e.to_string()))?),
                recorded_at: Utc::now(),
            },
            Err(e) => StepRecord {
                run_id: self.run_id,
                name: name.to_string(),
                attempt: 1,
                result: Err(e.to_string()),
                recorded_at: Utc::now(),
            },
        };
        self.store.record_step(record).await?;
        outcome
    }

    /// Durable delay. MVP note: still an in-process await (not persisted
    /// across worker restarts) — but now goes through the injected Clock,
    /// so TestClock can fast-forward it in tests via advance_time().
    pub async fn sleep(&self, _name: &str, duration: Duration) -> Result<(), WorkflowError> {
        self.clock.sleep(duration).await;
        Ok(())
    }

    /// Runs several steps concurrently. `FailFast` returns the first error as
    /// soon as it arrives and drops the still-pending futures — for a future
    /// mid-`.await` (e.g. blocked inside ctx.step), dropping it actually halts
    /// that work; this is real cancellation, not just an ignored later result.
    /// `CollectAll` always waits for every future and returns every outcome.
    pub async fn parallel<T, Fut, I>(
        &self,
        futs: I,
        policy: JoinPolicy,
    ) -> Result<Vec<T>, WorkflowError>
    where
        Fut: Future<Output = Result<T, WorkflowError>>,
        I: IntoIterator<Item = Fut>,
    {
        use futures::stream::FuturesUnordered;

        match policy {
            JoinPolicy::FailFast => {
                let mut pending: FuturesUnordered<Fut> = futs.into_iter().collect();
                let mut ok = Vec::with_capacity(pending.len());
                while let Some(result) = pending.next().await {
                    ok.push(result?); // '?' drops `pending` here, cancelling the rest
                }
                Ok(ok)
            }
            JoinPolicy::CollectAll => {
                let results = futures::future::join_all(futs).await;
                let mut ok = Vec::with_capacity(results.len());
                for r in results {
                    ok.push(r?);
                }
                Ok(ok)
            }
        }
    }

    pub async fn call<In, Out>(&self, workflow: &str, input: In) -> Result<Out, WorkflowError>
    where
        In: Serialize,
        Out: DeserializeOwned,
    {
        let input =
            serde_json::to_value(input).map_err(|e| WorkflowError::Internal(e.to_string()))?;
        let output = self.invoker.call(workflow, input).await?;
        serde_json::from_value(output).map_err(|e| WorkflowError::Internal(e.to_string()))
    }

    pub async fn spawn<In>(&self, workflow: &str, input: In) -> Result<RunId, WorkflowError>
    where
        In: Serialize,
    {
        let input =
            serde_json::to_value(input).map_err(|e| WorkflowError::Internal(e.to_string()))?;
        self.invoker.spawn(workflow, input).await
    }

    pub async fn publish<E: Event>(&self, event: E) -> Result<(), WorkflowError> {
        let payload =
            serde_json::to_value(&event).map_err(|e| WorkflowError::Internal(e.to_string()))?;
        self.publisher.publish(E::NAME, None, payload).await
    }

    /// Publish an event scoped to a specific `correlation_id`. Only
    /// `wait_for_event` calls subscribing with the same ID will receive it.
    pub async fn publish_correlated<E: Event>(
        &self,
        correlation_id: &str,
        event: E,
    ) -> Result<(), WorkflowError> {
        let payload =
            serde_json::to_value(&event).map_err(|e| WorkflowError::Internal(e.to_string()))?;
        self.publisher
            .publish(E::NAME, Some(correlation_id), payload)
            .await
    }

    pub fn log(&self, msg: &str) {
        tracing::info!(run_id = %self.run_id, "{msg}");
    }

    /// Suspends until a matching event arrives or the timeout elapses.
    /// `correlation_id` scopes delivery — only events published with the same
    /// ID are received. Pass `None` to receive the next broadcast event of
    /// that name regardless of correlation.
    pub async fn wait_for_event<E: Event>(
        &self,
        correlation_id: Option<&str>,
        timeout: Duration,
    ) -> Result<E, WorkflowError> {
        let mut stream = self.subscriber.subscribe(E::NAME, correlation_id).await?;
        match tokio::time::timeout(timeout, stream.next()).await {
            // A delivery gap (lag) must fail the wait — retrying blind could
            // double-execute the side effect this event was supposed to gate.
            Ok(Some(Err(e))) => Err(e),
            Ok(Some(Ok(payload))) => {
                serde_json::from_value(payload).map_err(|e| WorkflowError::Internal(e.to_string()))
            }
            Ok(None) => Err(WorkflowError::Internal(format!(
                "event stream '{}' closed unexpectedly",
                E::NAME
            ))),
            Err(_elapsed) => Err(WorkflowError::timeout(E::NAME, timeout)),
        }
    }
}

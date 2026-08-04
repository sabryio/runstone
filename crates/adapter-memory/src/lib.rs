use async_trait::async_trait;
use chrono::Utc;
use domain::{
    EventPublisher, EventSubscriber, Paginated, RunFilter, RunId, RunReader, RunSnapshot,
    RunStatus, StateStore, StepRecord, WorkflowError,
};
use futures::stream::BoxStream;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt as _;

#[derive(Default)]
struct Inner {
    runs: HashMap<RunId, RunSnapshot>,
    steps: HashMap<RunId, Vec<StepRecord>>,
    idempotency: HashMap<String, RunId>,
}

/// In-memory StateStore — the reference LSP substitute for adapter-postgres.
/// Same trait, same guarantees minus durability across process restarts.
pub struct MemoryStateStore {
    inner: RwLock<Inner>,
}

impl MemoryStateStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: RwLock::new(Inner::default()),
        })
    }
}

#[async_trait]
impl RunReader for MemoryStateStore {
    async fn get_run(&self, id: RunId) -> Result<RunSnapshot, WorkflowError> {
        self.inner
            .read()
            .await
            .runs
            .get(&id)
            .cloned()
            .ok_or(WorkflowError::NotFound { run_id: id })
    }

    async fn list_runs(&self, filter: RunFilter) -> Result<Paginated<RunSnapshot>, WorkflowError> {
        let guard = self.inner.read().await;
        let mut items: Vec<RunSnapshot> = guard
            .runs
            .values()
            .filter(|r| filter.workflow.as_deref().map_or(true, |w| w == r.workflow))
            .filter(|r| filter.since.map_or(true, |since| r.created_at >= since))
            .cloned()
            .collect();
        items.sort_by_key(|r| std::cmp::Reverse(r.created_at));
        if let Some(limit) = filter.limit {
            items.truncate(limit as usize);
        }
        Ok(Paginated {
            items,
            next_cursor: None,
        })
    }

    async fn history(&self, id: RunId) -> Result<Vec<StepRecord>, WorkflowError> {
        Ok(self.inner.read().await.steps.get(&id).cloned().unwrap_or_default())
    }
}

#[async_trait]
impl StateStore for MemoryStateStore {
    async fn create_run(
        &self,
        id: RunId,
        workflow: &str,
        input: serde_json::Value,
    ) -> Result<(), WorkflowError> {
        let now = Utc::now();
        let snapshot = RunSnapshot {
            id,
            workflow: workflow.to_string(),
            status: RunStatus::Pending,
            input,
            created_at: now,
            updated_at: now,
        };
        self.inner.write().await.runs.insert(id, snapshot);
        Ok(())
    }

    async fn record_step(&self, record: StepRecord) -> Result<(), WorkflowError> {
        self.inner
            .write()
            .await
            .steps
            .entry(record.run_id)
            .or_default()
            .push(record);
        Ok(())
    }

    async fn get_step_result(
        &self,
        run: RunId,
        step: &str,
    ) -> Result<Option<Result<serde_json::Value, String>>, WorkflowError> {
        Ok(self
            .inner
            .read()
            .await
            .steps
            .get(&run)
            .and_then(|records| records.iter().rev().find(|r| r.name == step))
            .map(|r| r.result.clone()))
    }

    async fn set_status(&self, id: RunId, status: RunStatus) -> Result<(), WorkflowError> {
        let mut guard = self.inner.write().await;
        let run = guard.runs.get_mut(&id).ok_or(WorkflowError::NotFound { run_id: id })?;
        run.status = status;
        run.updated_at = Utc::now();
        Ok(())
    }

    async fn find_by_idempotency_key(&self, key: &str) -> Result<Option<RunId>, WorkflowError> {
        Ok(self.inner.read().await.idempotency.get(key).copied())
    }

    async fn put_idempotency_key(&self, key: &str, run: RunId) -> Result<(), WorkflowError> {
        self.inner.write().await.idempotency.insert(key.to_string(), run);
        Ok(())
    }
}

/// Broadcast-based EventPublisher/Subscriber — swap for a Postgres
/// LISTEN/NOTIFY (or Redis) impl later behind the same two traits.
pub struct MemoryEventBus {
    channels: RwLock<HashMap<String, broadcast::Sender<serde_json::Value>>>,
}

impl MemoryEventBus {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            channels: RwLock::new(HashMap::new()),
        })
    }

    async fn sender_for(&self, name: &str) -> broadcast::Sender<serde_json::Value> {
        if let Some(tx) = self.channels.read().await.get(name) {
            return tx.clone();
        }
        let mut guard = self.channels.write().await;
        guard
            .entry(name.to_string())
            .or_insert_with(|| broadcast::channel(256).0)
            .clone()
    }
}

#[async_trait]
impl EventPublisher for MemoryEventBus {
    async fn publish(&self, name: &str, payload: serde_json::Value) -> Result<(), WorkflowError> {
        let tx = self.sender_for(name).await;
        let _ = tx.send(payload); // no subscribers is not an error
        Ok(())
    }
}

#[async_trait]
impl EventSubscriber for MemoryEventBus {
    async fn subscribe(&self, name: &str) -> Result<BoxStream<'static, serde_json::Value>, WorkflowError> {
        let tx = self.sender_for(name).await;
        let rx = tx.subscribe();
        let stream = BroadcastStream::new(rx).filter_map(|r| r.ok());
        Ok(Box::pin(stream))
    }
}

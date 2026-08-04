use crate::{
    Paginated, RunFilter, RunId, RunReader, RunSnapshot, RunStatus, StateStore, StepRecord,
    WorkflowError,
};
use async_trait::async_trait;
use chrono::Utc;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Default)]
struct Inner {
    runs: HashMap<RunId, RunSnapshot>,
    steps: HashMap<RunId, Vec<StepRecord>>,
    idempotency: HashMap<String, RunId>,
}

/// In-memory StateStore — the default storage adapter.
///
/// Keeps all workflow state in RAM. No durability across process restarts.
/// For production use with persistent storage, implement `StateStore` trait
/// with your own Postgres/SQLite/etc. adapter.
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

impl Default for MemoryStateStore {
    fn default() -> Self {
        Self {
            inner: RwLock::new(Inner::default()),
        }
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
            .filter(|r| filter.workflow.as_deref().is_none_or(|w| w == r.workflow))
            .filter(|r| filter.since.is_none_or(|since| r.created_at >= since))
            .filter(|r| filter.event_id.is_none_or(|eid| r.event_id == Some(eid)))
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
        Ok(self
            .inner
            .read()
            .await
            .steps
            .get(&id)
            .cloned()
            .unwrap_or_default())
    }
}

#[async_trait]
impl StateStore for MemoryStateStore {
    async fn create_run(
        &self,
        id: RunId,
        workflow: &str,
        input: serde_json::Value,
        event_id: Option<RunId>,
    ) -> Result<(), WorkflowError> {
        let now = Utc::now();
        let snapshot = RunSnapshot {
            id,
            workflow: workflow.to_string(),
            status: RunStatus::Pending,
            input,
            event_id,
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
        let run = guard
            .runs
            .get_mut(&id)
            .ok_or(WorkflowError::NotFound { run_id: id })?;
        run.status = status;
        run.updated_at = Utc::now();
        Ok(())
    }

    async fn find_by_idempotency_key(&self, key: &str) -> Result<Option<RunId>, WorkflowError> {
        Ok(self.inner.read().await.idempotency.get(key).copied())
    }

    async fn put_idempotency_key(&self, key: &str, run: RunId) -> Result<(), WorkflowError> {
        self.inner
            .write()
            .await
            .idempotency
            .insert(key.to_string(), run);
        Ok(())
    }
}

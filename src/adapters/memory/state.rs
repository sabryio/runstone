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
        let mut guard = self.inner.write().await;
        let run = guard
            .runs
            .get_mut(&record.run_id)
            .ok_or(WorkflowError::NotFound {
                run_id: record.run_id,
            })?;
        if run.status.is_terminal() {
            return Err(WorkflowError::InvalidTransition {
                run_id: record.run_id,
                from: run.status.label().to_string(),
                to: "step-recorded".to_string(),
            });
        }
        guard.steps.entry(record.run_id).or_default().push(record);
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
        // Minimal state machine (see StateStore::set_status): a terminal
        // `Completed`/`Cancelled` result may only be left via an explicit
        // restart to Running — never silently overwritten or destroyed.
        if run.status.is_terminal() && status != run.status {
            let restart = matches!(status, RunStatus::Running);
            if !restart {
                return Err(WorkflowError::InvalidTransition {
                    run_id: id,
                    from: run.status.label().to_string(),
                    to: status.label().to_string(),
                });
            }
        }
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

    async fn put_idempotency_key_if_absent(
        &self,
        key: &str,
        run: RunId,
    ) -> Result<Option<RunId>, WorkflowError> {
        let mut guard = self.inner.write().await;
        match guard.idempotency.entry(key.to_string()) {
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert(run);
                Ok(None)
            }
            std::collections::hash_map::Entry::Occupied(o) => Ok(Some(*o.get())),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::RunStatus;

    fn snap(id: RunId) -> RunSnapshot {
        RunSnapshot {
            id,
            workflow: "wf".into(),
            status: RunStatus::Pending,
            input: serde_json::json!({}),
            event_id: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    /// Terminal `Completed`/`Cancelled` results may only be left via an
    /// explicit restart — never silently overwritten or destroyed.
    #[tokio::test]
    async fn set_status_enforces_terminal_transitions() {
        let store = MemoryStateStore::new();
        let id = RunId::new();
        store.inner.write().await.runs.insert(id, snap(id));

        // Normal lifecycle writes pass.
        store.set_status(id, RunStatus::Running).await.unwrap();
        store
            .set_status(
                id,
                RunStatus::Completed {
                    output: serde_json::json!(7),
                },
            )
            .await
            .unwrap();

        // Cancelling a completed run — the result-destroying write — is rejected.
        let err = store
            .set_status(id, RunStatus::Cancelled)
            .await
            .expect_err("completed → cancelled must be rejected");
        assert!(matches!(err, WorkflowError::InvalidTransition { .. }));

        // Failed over a completed run likewise.
        assert!(store
            .set_status(id, RunStatus::Failed { error: "x".into() })
            .await
            .is_err());

        let run = store.get_run(id).await.unwrap();
        match run.status {
            RunStatus::Completed { output } => assert_eq!(output, serde_json::json!(7)),
            other => panic!("output destroyed by rejected transition: {}", other.label()),
        }

        // Explicit restart stays possible; from there everything flows again.
        store.set_status(id, RunStatus::Running).await.unwrap();
        store.set_status(id, RunStatus::Cancelled).await.unwrap();
        assert!(store.set_status(id, RunStatus::Cancelled).await.is_ok());
        assert!(store.set_status(id, RunStatus::Running).await.is_ok());
    }

    /// Step checkpoints are only accepted for live runs — no orphan records,
    /// no writes into terminal runs.
    #[tokio::test]
    async fn record_step_rejects_unknown_and_terminal_runs() {
        let store = MemoryStateStore::new();
        let ghost = RunId::new();

        let err = store
            .record_step(StepRecord {
                run_id: ghost,
                name: "s".into(),
                attempt: 1,
                result: Ok(serde_json::json!(1)),
                recorded_at: Utc::now(),
            })
            .await
            .expect_err("unknown run must be rejected");
        assert!(matches!(err, WorkflowError::NotFound { .. }), "{err}");

        let id = RunId::new();
        store.inner.write().await.runs.insert(id, snap(id));
        store.set_status(id, RunStatus::Cancelled).await.unwrap();

        let err = store
            .record_step(StepRecord {
                run_id: id,
                name: "s".into(),
                attempt: 1,
                result: Ok(serde_json::json!(1)),
                recorded_at: Utc::now(),
            })
            .await
            .expect_err("terminal run must be rejected");
        assert!(
            matches!(err, WorkflowError::InvalidTransition { .. }),
            "{err}"
        );
    }

    /// put_if_absent is a true atomic insert-or-get: first caller wins, later
    /// callers learn the winner instead of racing.
    #[tokio::test]
    async fn idempotency_key_cas_semantics() {
        let store = MemoryStateStore::new();
        let a = RunId::new();
        let b = RunId::new();

        assert_eq!(
            store.put_idempotency_key_if_absent("k", a).await.unwrap(),
            None,
            "first caller wins the key"
        );
        assert_eq!(
            store.put_idempotency_key_if_absent("k", b).await.unwrap(),
            Some(a),
            "second caller is told the canonical run"
        );
        assert_eq!(store.find_by_idempotency_key("k").await.unwrap(), Some(a));
    }
}

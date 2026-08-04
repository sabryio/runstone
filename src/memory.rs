//! Built-in memory-based implementations of storage and event traits.
//!
//! These are the default adapters shipped with the workflow engine. For production
//! use with persistent storage, implement the traits in `ports` with your own
//! Postgres/Redis/etc. adapters.

use crate::{
    EventPublisher, EventSubscriber, Paginated, RunFilter, RunId, RunReader, RunSnapshot,
    RunStatus, StateStore, StepRecord, WorkflowError,
};
use async_trait::async_trait;
use chrono::Utc;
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
            .filter(|r| filter.workflow.as_deref().map_or(true, |w| w == r.workflow))
            .filter(|r| filter.since.map_or(true, |since| r.created_at >= since))
            .filter(|r| filter.event_id.map_or(true, |eid| r.event_id == Some(eid)))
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

/// Broadcast-based event bus — the default event adapter.
///
/// Uses Tokio broadcast channels for in-process event delivery. Each event
/// carries an optional `correlation_id` alongside its payload. Subscribers
/// with a matching correlation ID receive only their events; subscribers with
/// `None` receive all events (fan-out for Registry subscriptions).
pub struct MemoryEventBus {
    channels: RwLock<HashMap<String, broadcast::Sender<(Option<String>, serde_json::Value)>>>,
}

impl MemoryEventBus {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            channels: RwLock::new(HashMap::new()),
        })
    }

    async fn sender_for(
        &self,
        name: &str,
    ) -> broadcast::Sender<(Option<String>, serde_json::Value)> {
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

impl Default for MemoryEventBus {
    fn default() -> Self {
        Self {
            channels: RwLock::new(HashMap::new()),
        }
    }
}

#[async_trait]
impl EventPublisher for MemoryEventBus {
    async fn publish(
        &self,
        name: &str,
        correlation_id: Option<&str>,
        payload: serde_json::Value,
    ) -> Result<(), WorkflowError> {
        let tx = self.sender_for(name).await;
        let _ = tx.send((correlation_id.map(|s| s.to_string()), payload));
        Ok(())
    }
}

#[async_trait]
impl EventSubscriber for MemoryEventBus {
    async fn subscribe(
        &self,
        name: &str,
        correlation_id: Option<&str>,
    ) -> Result<BoxStream<'static, serde_json::Value>, WorkflowError> {
        let tx = self.sender_for(name).await;
        let rx = tx.subscribe();
        let owned_id: Option<String> = correlation_id.map(|s| s.to_string());
        let stream = BroadcastStream::new(rx).filter_map(|r| r.ok()).filter_map(
            move |(event_cid, payload)| {
                let matches = match (&owned_id, &event_cid) {
                    // Subscriber wants all → always deliver
                    (None, _) => true,
                    // Subscriber wants specific ID → only deliver if it matches
                    (Some(wanted), Some(got)) => wanted == got,
                    // Subscriber wants specific ID but event has none → skip
                    (Some(_), None) => false,
                };
                if matches {
                    Some(payload)
                } else {
                    None
                }
            },
        );
        Ok(Box::pin(stream))
    }
}

// ============================================================================
// Test-only clock for fast-forwarding time in tests
// ============================================================================

#[cfg(any(test))]
use crate::Clock;
#[cfg(any(test))]
use std::time::Duration;
#[cfg(any(test))]
use tokio::sync::watch;

/// Test-only clock that allows fast-forwarding virtual time.
///
/// Drop-in substitute for `RealClock` that enables instant time progression
/// in tests without waiting for actual duration to elapse.
#[cfg(any(test))]
pub struct TestClock {
    elapsed: watch::Sender<Duration>,
    total: std::sync::Mutex<Duration>,
}

#[cfg(any(test))]
impl TestClock {
    pub fn new() -> Arc<Self> {
        let (tx, _rx) = watch::channel(Duration::ZERO);
        Arc::new(Self {
            elapsed: tx,
            total: std::sync::Mutex::new(Duration::ZERO),
        })
    }

    /// Fast-forwards virtual time, waking any `Context::sleep()` calls whose
    /// target has now been reached.
    pub fn advance_time(&self, by: Duration) {
        let mut total = self.total.lock().unwrap();
        *total += by;
        let _ = self.elapsed.send(*total);
    }
}

#[cfg(any(test))]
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

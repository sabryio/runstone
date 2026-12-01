use crate::application::Registry;
use crate::{RunId, WorkflowConfig, WorkflowError};

/// Per-workflow registration metadata sent by a worker on connect.
#[derive(Debug)]
pub struct WorkflowRegistration {
    pub name: String,
    pub concurrency_limit: Option<u32>,
}
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};

pub struct Lease {
    pub run_id: RunId,
    pub input: serde_json::Value,
}

/// An outstanding dispatch awaiting a remote worker's completion.
struct PendingEntry {
    tx: oneshot::Sender<Result<serde_json::Value, String>>,
    /// Workflow the run was dispatched to — lets disconnect cleanup find and
    /// resolve every lease that can now never complete.
    workflow: String,
}

/// SRP: manages the lease/complete protocol between the Rust orchestrator and
/// remote workers (TypeScript, Python, etc.). Workers register on connect,
/// announce their workflow names, and the hub wires up the queues and
/// Registry entries automatically — no Rust code changes needed to add new
/// workflows.
///
/// Pending-entry lifecycle: an entry exists from dispatch until the worker's
/// `complete()` consumes it, the awaiting future is dropped (cancel/timeout —
/// see `RemoteHub::abandon`), or the workflow loses its last worker
/// (`unregister_worker` resolves outstanding leases as failed). There is no
/// path that leaves an entry stranded.
#[derive(Default)]
pub struct RemoteHub {
    queues: Mutex<HashMap<String, mpsc::UnboundedSender<Lease>>>,
    receivers: Mutex<HashMap<String, Arc<AsyncMutex<mpsc::UnboundedReceiver<Lease>>>>>,
    pending: Mutex<HashMap<RunId, PendingEntry>>,
    /// worker_id -> set of workflow names it registered
    workers: Mutex<HashMap<String, HashSet<String>>>,
    /// Names this hub actually installed in the Registry. Disconnect cleanup
    /// must only remove what it owns — a remote worker that announces a name
    /// already registered natively must not unregister that native workflow
    /// when it leaves.
    owned: Mutex<HashSet<String>>,
}

impl RemoteHub {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Removes this run's pending entry without resolving it. Called by the
    /// awaiting future's drop guard: if the engine cancelled or timed out the
    /// run, nothing will ever call `complete()` for it — dropping the sender
    /// wakes the receiver side and keeps the map clean.
    pub(crate) fn abandon(&self, run_id: RunId) {
        self.pending.lock().remove(&run_id);
    }

    #[cfg(test)]
    pub fn pending_count(&self) -> usize {
        self.pending.lock().len()
    }

    /// Registers a workflow queue. Called internally when a worker connects.
    fn ensure_queue(&self, workflow: &str) {
        let mut queues = self.queues.lock();
        if queues.contains_key(workflow) {
            return;
        }
        let (tx, rx) = mpsc::unbounded_channel();
        queues.insert(workflow.to_string(), tx);
        self.receivers
            .lock()
            .insert(workflow.to_string(), Arc::new(AsyncMutex::new(rx)));
    }

    /// Called when a TypeScript (or any language) worker connects and announces
    /// the workflows it can execute. Dynamically creates queues and registers
    /// `RemoteWorkflow` entries in the given registry — no Rust restarts needed.
    pub fn register_worker(
        self: &Arc<Self>,
        worker_id: String,
        registrations: Vec<WorkflowRegistration>,
        registry: &Registry,
    ) {
        let mut workers = self.workers.lock();
        // Names already covered by a remote worker (this hub's `workers` map
        // only ever holds remote registrations), snapshotted before the
        // mutable borrow below so "native workflow with the same name" is
        // distinguishable from "another worker already registered it".
        let already_remote: HashSet<String> = workers.values().flatten().cloned().collect();
        let entry = workers.entry(worker_id.clone()).or_default();

        for reg in registrations {
            self.ensure_queue(&reg.name);
            let covered_by_remote = already_remote.contains(&reg.name);
            entry.insert(reg.name.clone());

            // Only register in the registry if not already present (another
            // worker may have registered the same workflow already).
            if registry.get(&reg.name).is_none() {
                use crate::RemoteWorkflow;
                let config = WorkflowConfig {
                    concurrency_limit: reg.concurrency_limit,
                    ..Default::default()
                };
                let rw = RemoteWorkflow::new_dynamic(reg.name.clone(), Arc::clone(self))
                    .with_config(config);
                registry.register_remote(reg.name.clone(), Arc::new(rw));
                self.owned.lock().insert(reg.name.clone());
            } else if !covered_by_remote {
                // A native (in-process) workflow owns this name. The worker's
                // handler is never dispatched to — say so instead of silently
                // shadowing or, worse, unregistering it on disconnect.
                tracing::warn!(
                    workflow = %reg.name,
                    worker_id = %worker_id,
                    "worker announced a workflow name already registered natively; keeping the native handler"
                );
            }
        }

        tracing::info!(worker_id = %worker_id, "worker registered");
    }

    /// Returns the workflow names registered by the given worker.
    /// Used by the HTTP layer to clean up subscriptions on disconnect.
    pub fn workflows_for_worker(&self, worker_id: &str) -> Vec<String> {
        self.workers
            .lock()
            .get(worker_id)
            .map(|wfs| wfs.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Whether this hub installed the registry entry for `name` (as opposed to
    /// a native Rust workflow that happens to share the name). The HTTP layer
    /// uses this to avoid attaching a remote worker's event subscriptions to a
    /// native workflow it never owned.
    pub fn is_owned(&self, name: &str) -> bool {
        self.owned.lock().contains(name)
    }

    /// Called when a worker disconnects (graceful stop or detected failure).
    /// Removes the workflow from the registry only if no other worker covers it.
    /// When coverage is gone, every outstanding lease for that workflow is
    /// resolved as failed immediately — otherwise each would hang `Running`
    /// until its timeout while awaiting a completion that can never arrive.
    pub fn unregister_worker(&self, worker_id: &str, registry: &Registry) {
        let mut workers = self.workers.lock();
        let Some(workflows) = workers.remove(worker_id) else {
            return;
        };

        for name in &workflows {
            // If another worker still covers this workflow, keep the registration.
            let still_covered = workers.values().any(|wfs| wfs.contains(name.as_str()));
            if !still_covered {
                // Only remove a registration this hub installed. A native
                // workflow that happens to share the name stays registered.
                let ours = self.owned.lock().remove(name);
                if ours {
                    registry.unregister_remote(name);
                }
                self.queues.lock().remove(name.as_str());
                self.receivers.lock().remove(name.as_str());

                let orphaned: Vec<RunId> = {
                    let pending = self.pending.lock();
                    pending
                        .iter()
                        .filter(|(_, entry)| entry.workflow == *name)
                        .map(|(id, _)| *id)
                        .collect()
                };
                for run_id in orphaned {
                    if let Some(entry) = self.pending.lock().remove(&run_id) {
                        // Send fails only when the awaiting side was already
                        // dropped (run cancelled or timed out): nobody is left
                        // to notify, so there is nothing to recover.
                        let _ = entry.tx.send(Err(format!(
                            "workflow '{name}' has no workers remaining; lease aborted"
                        )));
                    }
                }

                tracing::info!(workflow = %name, "workflow unregistered — no workers remaining");
            }
        }

        tracing::info!(worker_id = %worker_id, "worker unregistered");
    }

    pub async fn enqueue(
        &self,
        workflow: &str,
        run_id: RunId,
        input: serde_json::Value,
        completion: oneshot::Sender<Result<serde_json::Value, String>>,
    ) -> Result<(), WorkflowError> {
        // Validate BEFORE touching `pending` — an early return here must not
        // strand the completion channel in the map.
        let tx = self.queues.lock().get(workflow).cloned().ok_or_else(|| {
            WorkflowError::UnknownWorkflow {
                name: workflow.to_string(),
            }
        })?;
        self.pending.lock().insert(
            run_id,
            PendingEntry {
                tx: completion,
                workflow: workflow.to_string(),
            },
        );
        if tx.send(Lease { run_id, input }).is_err() {
            // Queue vanished between lookup and send (last worker unregistered
            // mid-dispatch). Resolve the waiter as failed instead of leaking.
            if let Some(entry) = self.pending.lock().remove(&run_id) {
                // Same as above: a closed receiver means the run is already
                // gone (cancelled/timed out), not an error to act on.
                let _ = entry.tx.send(Err("remote worker channel closed".into()));
            }
            return Err(WorkflowError::Internal(
                "remote worker channel closed".into(),
            ));
        }
        Ok(())
    }

    /// Long-polls up to `timeout` for the next lease — lets a worker avoid
    /// busy-spinning while idle.
    pub async fn poll(
        &self,
        workflow: &str,
        timeout: Duration,
    ) -> Result<Option<Lease>, WorkflowError> {
        let recv_arc = self
            .receivers
            .lock()
            .get(workflow)
            .cloned()
            .ok_or_else(|| WorkflowError::UnknownWorkflow {
                name: workflow.to_string(),
            })?;
        let mut rx = recv_arc.lock().await;
        match tokio::time::timeout(timeout, rx.recv()).await {
            Ok(Some(lease)) => Ok(Some(lease)),
            Ok(None) => Ok(None),
            Err(_) => Ok(None),
        }
    }

    pub fn complete(
        &self,
        run_id: RunId,
        result: Result<serde_json::Value, String>,
    ) -> Result<(), WorkflowError> {
        let entry = self
            .pending
            .lock()
            .remove(&run_id)
            .ok_or(WorkflowError::NotFound { run_id })?;
        entry
            .tx
            .send(result)
            .map_err(|_| WorkflowError::Internal("run is no longer awaiting completion".into()))
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::Registry;

    fn registration(name: &str) -> WorkflowRegistration {
        WorkflowRegistration {
            name: name.to_string(),
            concurrency_limit: None,
        }
    }

    /// Dispatching to an unknown workflow must fail WITHOUT stranding the
    /// completion channel in `pending`.
    #[tokio::test]
    async fn enqueue_unknown_workflow_does_not_leak_pending_entry() {
        let hub = RemoteHub::new();
        let (tx, _rx) = oneshot::channel();

        let err = hub
            .enqueue("ghost", RunId::new(), serde_json::json!({}), tx)
            .await
            .expect_err("unknown workflow");
        assert!(matches!(err, WorkflowError::UnknownWorkflow { .. }));

        assert_eq!(hub.pending_count(), 0, "no stranded pending entries");
    }

    /// abandon() (the awaiting future's drop guard) removes the entry, after
    /// which a late complete() reports NotFound instead of resurrecting a
    /// cancelled run.
    #[tokio::test]
    async fn abandon_cleans_pending_and_late_complete_is_not_found() {
        let registry = Registry::new();
        let hub = RemoteHub::new();
        hub.register_worker("w1".into(), vec![registration("wf")], &registry);

        let run_id = RunId::new();
        let (tx, _rx) = oneshot::channel();
        hub.enqueue("wf", run_id, serde_json::json!({}), tx)
            .await
            .unwrap();
        assert_eq!(hub.pending_count(), 1);

        // Engine cancelled/timed out the awaiting future:
        hub.abandon(run_id);
        assert_eq!(hub.pending_count(), 0);

        // Worker's late completion is a clean NotFound.
        let err = hub
            .complete(run_id, Ok(serde_json::json!({})))
            .expect_err("late complete after abandon");
        assert!(matches!(err, WorkflowError::NotFound { .. }));
    }

    /// When the last worker for a workflow leaves, its outstanding lease is
    /// resolved with an explicit error — the awaiting run fails fast instead
    /// of hanging until timeout.
    #[tokio::test]
    async fn last_worker_disconnect_resolves_outstanding_lease() {
        let registry = Registry::new();
        let hub = RemoteHub::new();
        hub.register_worker("w1".into(), vec![registration("wf")], &registry);

        let run_id = RunId::new();
        let (tx, rx) = oneshot::channel();
        hub.enqueue("wf", run_id, serde_json::json!({}), tx)
            .await
            .unwrap();

        // Simulate the worker having taken the lease (queue drained), then dying.
        let lease = hub
            .poll("wf", Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.run_id, run_id);
        assert_eq!(hub.pending_count(), 1);

        hub.unregister_worker("w1", &registry);

        // The awaiting future wakes immediately with the disconnect reason.
        let outcome = tokio::time::timeout(Duration::from_secs(2), rx)
            .await
            .expect("lease must resolve on disconnect, not hang")
            .expect("sender alive until resolution");
        assert!(
            outcome.unwrap_err().contains("no workers remaining"),
            "disconnect must surface as failure"
        );
        assert_eq!(hub.pending_count(), 0, "no stranded pending entries");
    }

    /// A remote worker that announces a name already registered by a native
    /// Rust workflow must not take that native workflow down with it on
    /// disconnect (the old cleanup removed every name unconditionally).
    #[tokio::test]
    async fn worker_disconnect_keeps_natively_registered_workflow() {
        struct Native;
        impl crate::Workflow for Native {
            const NAME: &'static str = "shared";
            type Input = serde_json::Value;
            type Output = serde_json::Value;

            fn run(
                &self,
                _ctx: crate::Context,
                _input: Self::Input,
            ) -> futures::future::BoxFuture<'static, Result<Self::Output, WorkflowError>>
            {
                Box::pin(async { Ok(serde_json::json!({ "native": true })) })
            }
        }

        let mut registry = Registry::new();
        registry.register(Native);
        let hub = RemoteHub::new();
        hub.register_worker("w1".into(), vec![registration("shared")], &registry);

        hub.unregister_worker("w1", &registry);

        assert!(
            registry.get("shared").is_some(),
            "the native workflow must survive a remote worker's disconnect"
        );
    }
}

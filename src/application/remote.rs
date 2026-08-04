use crate::application::Registry;
use crate::{RunId, WorkflowConfig, WorkflowError};

/// Per-workflow registration metadata sent by a worker on connect.
#[derive(Debug)]
pub struct WorkflowRegistration {
    pub name: String,
    pub concurrency_limit: Option<u32>,
}
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex};

pub struct Lease {
    pub run_id: RunId,
    pub input: serde_json::Value,
}

/// SRP: manages the lease/complete protocol between the Rust orchestrator and
/// remote workers (TypeScript, Python, etc.). Workers register on connect,
/// announce their workflow names, and the hub wires up the queues and
/// Registry entries automatically — no Rust code changes needed to add new
/// workflows.
#[derive(Default)]
pub struct RemoteHub {
    queues: StdMutex<HashMap<String, mpsc::UnboundedSender<Lease>>>,
    receivers: StdMutex<HashMap<String, Arc<AsyncMutex<mpsc::UnboundedReceiver<Lease>>>>>,
    pending: StdMutex<HashMap<RunId, oneshot::Sender<Result<serde_json::Value, String>>>>,
    /// worker_id -> set of workflow names it registered
    workers: StdMutex<HashMap<String, HashSet<String>>>,
}

impl RemoteHub {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Registers a workflow queue. Called internally when a worker connects.
    fn ensure_queue(&self, workflow: &str) {
        let mut queues = self.queues.lock().unwrap();
        if queues.contains_key(workflow) {
            return;
        }
        let (tx, rx) = mpsc::unbounded_channel();
        queues.insert(workflow.to_string(), tx);
        self.receivers
            .lock()
            .unwrap()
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
        let mut workers = self.workers.lock().unwrap();
        let entry = workers.entry(worker_id).or_default();

        for reg in registrations {
            self.ensure_queue(&reg.name);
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
                registry.register_remote(reg.name, Arc::new(rw));
            }
        }

        tracing::info!(
            worker_id = %workers.keys().last().unwrap_or(&String::new()),
            "worker registered"
        );
    }

    /// Returns the workflow names registered by the given worker.
    /// Used by the HTTP layer to clean up subscriptions on disconnect.
    pub fn workflows_for_worker(&self, worker_id: &str) -> Vec<String> {
        self.workers
            .lock()
            .unwrap()
            .get(worker_id)
            .map(|wfs| wfs.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Called when a worker disconnects (graceful stop or detected failure).
    /// Removes the workflow from the registry only if no other worker covers it.
    pub fn unregister_worker(&self, worker_id: &str, registry: &Registry) {
        let mut workers = self.workers.lock().unwrap();
        let Some(workflows) = workers.remove(worker_id) else {
            return;
        };

        for name in &workflows {
            // If another worker still covers this workflow, keep the registration.
            let still_covered = workers.values().any(|wfs| wfs.contains(name.as_str()));
            if !still_covered {
                registry.unregister_remote(name);
                self.queues.lock().unwrap().remove(name.as_str());
                self.receivers.lock().unwrap().remove(name.as_str());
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
        self.pending.lock().unwrap().insert(run_id, completion);
        let tx = self
            .queues
            .lock()
            .unwrap()
            .get(workflow)
            .cloned()
            .ok_or_else(|| WorkflowError::UnknownWorkflow {
                name: workflow.to_string(),
            })?;
        tx.send(Lease { run_id, input })
            .map_err(|_| WorkflowError::Internal("remote worker channel closed".into()))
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
            .unwrap()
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
        let tx = self
            .pending
            .lock()
            .unwrap()
            .remove(&run_id)
            .ok_or(WorkflowError::NotFound { run_id })?;
        tx.send(result)
            .map_err(|_| WorkflowError::Internal("run is no longer awaiting completion".into()))
    }
}

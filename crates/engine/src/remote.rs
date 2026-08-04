use domain::{RunId, WorkflowError};
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex};

pub struct Lease {
    pub run_id: RunId,
    pub input: serde_json::Value,
}

/// SRP: only responsibility is handing work to whichever process asks for it
/// next and routing the eventual result back to the waiting run. It knows
/// nothing about HTTP or TypeScript — api-http's lease/complete routes are a
/// thin translation layer on top of this (same principle as every other
/// adapter in this workspace).
#[derive(Default)]
pub struct RemoteHub {
    queues: StdMutex<HashMap<String, mpsc::UnboundedSender<Lease>>>,
    receivers: StdMutex<HashMap<String, Arc<AsyncMutex<mpsc::UnboundedReceiver<Lease>>>>>,
    pending: StdMutex<HashMap<RunId, oneshot::Sender<Result<serde_json::Value, String>>>>,
}

impl RemoteHub {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Called once per remote workflow name at startup (by RemoteWorkflow::new).
    pub fn register(&self, workflow: &str) {
        let (tx, rx) = mpsc::unbounded_channel();
        self.queues.lock().unwrap().insert(workflow.to_string(), tx);
        self.receivers
            .lock()
            .unwrap()
            .insert(workflow.to_string(), Arc::new(AsyncMutex::new(rx)));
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
            .ok_or_else(|| WorkflowError::UnknownWorkflow { name: workflow.to_string() })?;
        tx.send(Lease { run_id, input })
            .map_err(|_| WorkflowError::Internal("remote worker channel closed".into()))
    }

    /// Long-polls up to `timeout` for the next lease — this is what lets a
    /// TS worker's poll loop avoid busy-spinning while idle.
    pub async fn poll(&self, workflow: &str, timeout: Duration) -> Result<Option<Lease>, WorkflowError> {
        let recv_arc = self
            .receivers
            .lock()
            .unwrap()
            .get(workflow)
            .cloned()
            .ok_or_else(|| WorkflowError::UnknownWorkflow { name: workflow.to_string() })?;
        let mut rx = recv_arc.lock().await;
        match tokio::time::timeout(timeout, rx.recv()).await {
            Ok(Some(lease)) => Ok(Some(lease)),
            Ok(None) => Ok(None), // sender dropped — treat as "nothing right now"
            Err(_) => Ok(None),   // long-poll timeout elapsed with no work
        }
    }

    pub fn complete(&self, run_id: RunId, result: Result<serde_json::Value, String>) -> Result<(), WorkflowError> {
        let tx = self
            .pending
            .lock()
            .unwrap()
            .remove(&run_id)
            .ok_or(WorkflowError::NotFound { run_id })?;
        tx.send(result)
            .map_err(|_| WorkflowError::Internal("run is no longer awaiting a completion".into()))
    }
}

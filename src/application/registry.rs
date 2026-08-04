use crate::{ErasedWorkflow, WorkflowConfig};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// A subscription maps an event's JSON payload to a target workflow's input.
#[derive(Clone)]
pub struct Subscription {
    pub workflow: String,
    pub map: fn(serde_json::Value) -> serde_json::Value,
}

/// SRP: owns the name -> workflow mapping and the event -> subscription
/// fan-out table. Uses RwLock to allow dynamic registration after startup
/// (e.g. TypeScript workers registering their workflows on connect).
#[derive(Default, Clone)]
pub struct Registry {
    workflows: Arc<RwLock<HashMap<String, Arc<dyn ErasedWorkflow>>>>,
    subscriptions: Arc<RwLock<HashMap<String, Vec<Subscription>>>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register<W: ErasedWorkflow + 'static>(&mut self, workflow: W) -> &mut Self {
        let name = workflow.name().to_string();
        self.workflows
            .write()
            .unwrap()
            .insert(name, Arc::new(workflow));
        self
    }

    /// Dynamically registers a remote workflow by name at runtime.
    /// Called by the HTTP server when a TypeScript worker connects and
    /// announces its workflow capabilities — no Rust code changes needed
    /// to add new workflows.
    pub fn register_remote(&self, name: String, workflow: Arc<dyn ErasedWorkflow>) {
        self.workflows.write().unwrap().insert(name, workflow);
    }

    /// Removes a remote workflow registration — called when a worker disconnects.
    pub fn unregister_remote(&self, name: &str) {
        self.workflows.write().unwrap().remove(name);
    }

    /// Registers `workflow` to run whenever `event` is published, applying
    /// `map` to translate the event payload into that workflow's input shape.
    pub fn subscribe(
        &mut self,
        event: &str,
        workflow: &str,
        map: fn(serde_json::Value) -> serde_json::Value,
    ) -> &mut Self {
        self.subscriptions
            .write()
            .unwrap()
            .entry(event.to_string())
            .or_default()
            .push(Subscription {
                workflow: workflow.to_string(),
                map,
            });
        self
    }

    /// Dynamically subscribes a remote workflow to an event using the identity
    /// map — the event payload is passed directly as the workflow's input.
    /// Idempotent: if the subscription already exists it is not duplicated.
    /// Called when a TypeScript worker registers and declares its event bindings.
    pub fn subscribe_remote(&self, event: &str, workflow: &str) {
        let mut subs = self.subscriptions.write().unwrap();
        let entries = subs.entry(event.to_string()).or_default();
        // Idempotent: skip if this workflow is already subscribed to this event.
        if entries.iter().any(|s| s.workflow == workflow) {
            return;
        }
        entries.push(Subscription {
            workflow: workflow.to_string(),
            map: |payload| payload,
        });
    }

    /// Removes all dynamic subscriptions that target `workflow`.
    /// Called when the last worker covering that workflow disconnects.
    pub fn unsubscribe_remote(&self, workflow: &str) {
        let mut subs = self.subscriptions.write().unwrap();
        for entries in subs.values_mut() {
            entries.retain(|s| s.workflow != workflow);
        }
        // Drop empty event buckets so subscribers_for returns clean results.
        subs.retain(|_, entries| !entries.is_empty());
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn ErasedWorkflow>> {
        self.workflows.read().unwrap().get(name).cloned()
    }

    pub fn config_for(&self, name: &str) -> Option<WorkflowConfig> {
        self.workflows.read().unwrap().get(name).map(|w| w.config())
    }

    pub fn names(&self) -> Vec<String> {
        self.workflows.read().unwrap().keys().cloned().collect()
    }

    pub fn subscribers_for(&self, event: &str) -> Vec<Subscription> {
        self.subscriptions
            .read()
            .unwrap()
            .get(event)
            .cloned()
            .unwrap_or_default()
    }
}

use crate::{ErasedWorkflow, WorkflowConfig};
use std::collections::HashMap;
use std::sync::Arc;

/// A subscription maps an event's JSON payload to a target workflow's input.
/// OCP: registering a new subscriber is a `subscribe` call — the publisher
/// (Orchestrator::publish) never changes to know about it.
#[derive(Clone)]
pub struct Subscription {
    pub workflow: &'static str,
    pub map: fn(serde_json::Value) -> serde_json::Value,
}

/// SRP: owns the name -> workflow mapping and the event -> subscription
/// fan-out table. Nothing else.
#[derive(Default, Clone)]
pub struct Registry {
    workflows: HashMap<&'static str, Arc<dyn ErasedWorkflow>>,
    subscriptions: HashMap<String, Vec<Subscription>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register<W: ErasedWorkflow + 'static>(&mut self, workflow: W) -> &mut Self {
        let name = workflow.name();
        self.workflows.insert(name, Arc::new(workflow));
        self
    }

    /// Registers `workflow` to run whenever `event` is published, applying
    /// `map` to translate the event payload into that workflow's input shape.
    pub fn subscribe(
        &mut self,
        event: &str,
        workflow: &'static str,
        map: fn(serde_json::Value) -> serde_json::Value,
    ) -> &mut Self {
        self.subscriptions
            .entry(event.to_string())
            .or_default()
            .push(Subscription { workflow, map });
        self
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn ErasedWorkflow>> {
        self.workflows.get(name).cloned()
    }

    pub fn config_for(&self, name: &str) -> Option<WorkflowConfig> {
        self.workflows.get(name).map(|w| w.config())
    }

    pub fn names(&self) -> Vec<&'static str> {
        self.workflows.keys().copied().collect()
    }

    pub fn subscribers_for(&self, event: &str) -> &[Subscription] {
        self.subscriptions
            .get(event)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }
}

use axum::extract::FromRef;
use std::sync::Arc;
use workflow_engine::{EventSubscriber, Orchestrator, RealtimeBus, Registry, RemoteHub};

// DIP: AppState depends on trait abstractions (EventSubscriber, RealtimeBus), not concrete types
#[derive(Clone)]
pub struct AppState {
    pub orchestrator: Arc<Orchestrator>,
    pub remote: Arc<RemoteHub>,
    pub registry: Registry,
    pub event_bus: Arc<dyn EventSubscriber>,
    pub realtime_bus: Arc<dyn RealtimeBus>,
}

impl FromRef<AppState> for Arc<Orchestrator> {
    fn from_ref(state: &AppState) -> Self {
        state.orchestrator.clone()
    }
}

impl FromRef<AppState> for Arc<RemoteHub> {
    fn from_ref(state: &AppState) -> Self {
        state.remote.clone()
    }
}

impl FromRef<AppState> for Registry {
    fn from_ref(state: &AppState) -> Self {
        state.registry.clone()
    }
}

impl FromRef<AppState> for Arc<dyn EventSubscriber> {
    fn from_ref(state: &AppState) -> Self {
        state.event_bus.clone()
    }
}

impl FromRef<AppState> for Arc<dyn RealtimeBus> {
    fn from_ref(state: &AppState) -> Self {
        state.realtime_bus.clone()
    }
}

use super::AppState;
use crate::bootstrap::Config;
use std::sync::Arc;
use workflow_engine::{
    BroadcastRealtimeBus, MemoryEventBus, MemoryStateStore, Orchestrator, Registry, RemoteHub,
};

// SRP: Builds dependency graph from configuration
pub fn build_app(_config: Config) -> AppState {
    let registry = Registry::new();
    let remote_hub = RemoteHub::new();
    let store = MemoryStateStore::new();
    let bus = MemoryEventBus::new();
    let realtime_bus = Arc::new(BroadcastRealtimeBus::new());

    let orchestrator = Orchestrator::new(
        registry.clone(),
        store,
        bus.clone(),
        bus.clone(),
        realtime_bus.clone(),
    );

    AppState {
        orchestrator,
        remote: remote_hub,
        registry,
        event_bus: bus,
        realtime_bus,
    }
}

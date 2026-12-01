use super::AppState;
use runstone_core::{
    BroadcastRealtimeBus, MemoryEventBus, MemoryStateStore, Orchestrator, Registry, RemoteHub,
};
use std::sync::Arc;

// SRP: Builds the dependency graph — no configuration, I/O, or side effects.
//
// All adapters are in-memory: runs and checkpoints are lost on restart. A
// durable deployment replaces `MemoryStateStore`/`MemoryEventBus` here.
pub fn build_app() -> AppState {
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

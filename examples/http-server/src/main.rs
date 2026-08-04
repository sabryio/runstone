mod routes;

use std::sync::Arc;
use workflow_engine::{
    memory::{MemoryEventBus, MemoryStateStore},
    BroadcastRealtimeBus, Orchestrator, Registry, RemoteHub,
};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    // Empty registry — workflows and event subscriptions are registered
    // dynamically when TypeScript workers connect via POST /internal/workers.
    let registry = Registry::new();
    let remote_hub = RemoteHub::new();

    let store = MemoryStateStore::new();
    let bus = MemoryEventBus::new();
    let realtime_bus = Arc::new(BroadcastRealtimeBus::new());

    // bus is passed to both the Orchestrator (for publish) and the router
    // (so the wait_event handler can subscribe directly to the same bus).
    let orchestrator = Orchestrator::new(
        registry.clone(),
        store,
        bus.clone(),
        bus.clone(),
        realtime_bus.clone(),
    );

    let app = routes::router(orchestrator, remote_hub, registry, bus, realtime_bus);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await.unwrap();
    tracing::info!("workflow-engine listening on :8080");
    axum::serve(listener, app).await.unwrap();
}

mod routes;

use workflow_engine::{
    memory::{MemoryEventBus, MemoryStateStore},
    Orchestrator, Registry, RemoteHub,
};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    // Empty registry — workflows are registered dynamically when TypeScript
    // (or any language) workers connect via POST /internal/workers.
    // No Rust workflow code or server restarts needed to add new workflows.
    let registry = Registry::new();
    let remote_hub = RemoteHub::new();

    let store = MemoryStateStore::new();
    let bus = MemoryEventBus::new();
    let orchestrator = Orchestrator::new(registry.clone(), store, bus.clone(), bus);

    let app = routes::router(orchestrator, remote_hub, registry);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await.unwrap();
    tracing::info!("workflow-engine listening on :8080");
    axum::serve(listener, app).await.unwrap();
}

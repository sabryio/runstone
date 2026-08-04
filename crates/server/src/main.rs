mod workflows;

use adapter_memory::{MemoryEventBus, MemoryStateStore};
use engine::{Orchestrator, RemoteHub, RemoteWorkflow, Registry};
use workflows::flaky_task::FlakyTask;
use workflows::onboard_user::OnboardUser;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    // Composition root: this is the ONLY place concrete types (MemoryStateStore,
    // MemoryEventBus) are named. Every other crate depends on domain's traits.
    let remote_hub = RemoteHub::new();
    let mut registry = Registry::new();
    registry.register(OnboardUser);
    registry.register(FlakyTask);
    // "send_invoice" has no Rust handler at all — RemoteWorkflow delegates
    // its execution entirely to whichever process polls /internal/lease for
    // it (the TS worker in sdks/typescript/examples/worker.ts).
    registry.register(RemoteWorkflow::new("send_invoice", remote_hub.clone()));
    // Event fan-out demo: publishing "user.signed_up" auto-triggers onboard_user,
    // mapping the event payload's "user_id" into OnboardUserInput.
    registry.subscribe("user.signed_up", "onboard_user", |payload| payload);

    let store = MemoryStateStore::new();
    let bus = MemoryEventBus::new();
    let orchestrator = Orchestrator::new(registry, store, bus.clone(), bus);

    let app = api_http::router(orchestrator, remote_hub);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await.unwrap();
    tracing::info!("workflow-engine listening on :8080");
    axum::serve(listener, app).await.unwrap();
}

use crate::composition::AppState;
use crate::handlers;
use axum::routing::{delete, get, post};
use axum::Router;

// SRP: Router assembly only — no TCP binding, no side effects
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/trigger/:workflow", post(handlers::trigger))
        .route("/schedule/:workflow", post(handlers::schedule))
        .route("/publish/*event", post(handlers::publish))
        .route("/runs", get(handlers::list_runs))
        .route("/runs/:id", get(handlers::get_run))
        .route("/runs/:id/history", get(handlers::history))
        .route("/runs/:id/steps", post(handlers::write_step))
        .route("/runs/:id/cancel", post(handlers::cancel))
        .route("/runs/:id/retry", post(handlers::retry))
        .route("/health", get(handlers::health))
        .route("/metrics", get(handlers::metrics))
        .route(
            "/channels/:channel/subscribe",
            get(handlers::subscribe_channel),
        )
        .route("/internal/lease/:workflow", get(handlers::lease))
        .route("/internal/complete/:run_id", post(handlers::complete))
        .route("/internal/events/*event_name", get(handlers::wait_event))
        .route(
            "/internal/realtime/publish",
            post(handlers::realtime_publish),
        )
        .route("/internal/workers", post(handlers::register_worker))
        .route("/internal/fetch/:run_id", post(handlers::execute_fetch))
        .route(
            "/internal/workers/:worker_id",
            delete(handlers::unregister_worker),
        )
        .route("/admin/pause/:workflow", post(handlers::pause_workflow))
        .route("/admin/resume/:workflow", post(handlers::resume_workflow))
        .route("/admin/drain", post(handlers::drain))
        .route("/admin/dead-letters/:workflow", get(handlers::dead_letters))
        .route(
            "/admin/dead-letters/:id/requeue",
            post(handlers::requeue_dead_letter),
        )
        .with_state(state)
}

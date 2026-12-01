use crate::composition::AppState;
use crate::handlers;
use axum::Router;
use axum::routing::{delete, get, post};

/// SRP: Router assembly only — no TCP binding, no side effects. Callers can
/// embed this router in a larger axum application.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/trigger/{workflow}", post(handlers::trigger))
        .route("/schedule/{workflow}", post(handlers::schedule))
        .route("/publish/{*event}", post(handlers::publish))
        .route("/runs", get(handlers::list_runs))
        .route("/runs/{id}", get(handlers::get_run))
        .route("/runs/{id}/history", get(handlers::history))
        .route("/runs/{id}/steps", post(handlers::write_step))
        .route("/runs/{id}/cancel", post(handlers::cancel))
        .route("/runs/{id}/retry", post(handlers::retry))
        .route("/health", get(handlers::health))
        .route("/metrics", get(handlers::metrics))
        .route(
            "/channels/{channel}/subscribe",
            get(handlers::subscribe_channel),
        )
        .route("/internal/lease/{workflow}", get(handlers::lease))
        .route("/internal/complete/{run_id}", post(handlers::complete))
        .route("/internal/events/{*event_name}", get(handlers::wait_event))
        .route(
            "/internal/realtime/publish",
            post(handlers::realtime_publish),
        )
        .route("/internal/workers", post(handlers::register_worker))
        .route("/internal/fetch/{run_id}", post(handlers::execute_fetch))
        .route(
            "/internal/workers/{worker_id}",
            delete(handlers::unregister_worker),
        )
        .route("/admin/pause/{workflow}", post(handlers::pause_workflow))
        .route("/admin/resume/{workflow}", post(handlers::resume_workflow))
        .route("/admin/drain", post(handlers::drain))
        .route(
            "/admin/dead-letters/{workflow}",
            get(handlers::dead_letters),
        )
        .route(
            "/admin/dead-letters/{id}/requeue",
            post(handlers::requeue_dead_letter),
        )
        .with_state(state)
}

/// Binds `addr` and serves the router until the process is stopped.
///
/// The bound address is logged from the listener rather than the request, so
/// `port = 0` (ephemeral port) reports the port actually in use.
pub async fn serve(state: AppState, addr: impl tokio::net::ToSocketAddrs) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    match listener.local_addr() {
        Ok(local) => tracing::info!(%local, "runstone listening"),
        Err(_) => tracing::info!("runstone listening"),
    }
    axum::serve(listener, router(state)).await
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::composition::build_app;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    async fn get(state: AppState, uri: &str) -> (StatusCode, serde_json::Value) {
        let res = router(state)
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .expect("router is infallible");
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        let json = if bytes.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null)
        };
        (status, json)
    }

    #[tokio::test]
    async fn health_is_ok_and_lists_workflows() {
        let (status, body) = get(build_app(), "/health").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "ok");
        assert_eq!(body["workflows"], serde_json::json!([]));
    }

    /// A draining engine rejects new work, so the health endpoint must stop
    /// advertising itself as ready — otherwise a load balancer keeps routing
    /// traffic that will only fail.
    #[tokio::test]
    async fn health_reports_unavailable_while_draining() {
        let state = build_app();
        runstone_core::AdminClient::new(state.orchestrator.clone())
            .drain(std::time::Duration::from_millis(50))
            .await
            .unwrap();

        let (status, body) = get(state, "/health").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "draining");
    }

    /// A typo'd status filter used to be ignored, returning every run as if
    /// the filter matched. It must be a 400 with the uniform error shape.
    #[tokio::test]
    async fn unknown_status_filter_is_a_bad_request() {
        let (status, body) = get(build_app(), "/runs?status=shipped").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid_input");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("shipped"),
            "error should name the offending value: {body}"
        );
    }

    #[tokio::test]
    async fn unknown_run_id_is_not_found() {
        let (status, body) = get(build_app(), "/runs/not-a-uuid").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid_input");
    }
}
